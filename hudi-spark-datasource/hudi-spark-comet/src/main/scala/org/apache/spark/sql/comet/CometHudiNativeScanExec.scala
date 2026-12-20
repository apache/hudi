/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.spark.sql.comet

import org.apache.hudi.HoodieFileIndex
import org.apache.hudi.comet.HudiCometScanProvider

import org.apache.comet.serde.OperatorOuterClass
import org.apache.comet.serde.OperatorOuterClass.Operator

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.expressions.{And, Attribute, AttributeReference, BoundReference, Expression, PlanExpression, Predicate}
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.plans.physical.{Partitioning, UnknownPartitioning}
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan, SQLExecution}
import org.apache.spark.sql.execution.datasources.PartitionDirectory
import org.apache.spark.sql.execution.datasources.parquet.HoodieFileGroupReaderBasedFileFormat
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.vectorized.ColumnarBatch

/**
 * Native Hudi scan operator, executing through hudi-rs inside Comet.
 *
 * The Spark side plans the read as usual (Hudi file index, partition pruning, file slice
 * grouping); this node carries the per-partition file slices as serialized planning data. The
 * native operator opens the table from hoodie.properties under the table base URI and reads each
 * slice (Parquet decode plus log-file merge) off the JVM.
 *
 * The tasks are planned when this node executes, over the partitions the scan lists then.
 * `runtimeFilters` are the partition filters that hold a subquery (dynamic partition pruning, or
 * a scalar subquery); Spark resolves them first, and only the partitions they keep are planned.
 * `canonicalScan` is the Spark scan's canonical form without them; together with the normalized
 * `runtimeFilters` it decides when two scans are the same.
 */
case class CometHudiNativeScanExec(
    override val nativeOp: Operator,
    override val output: Seq[Attribute],
    @transient override val originalPlan: FileSourceScanExec,
    override val serializedPlanOpt: SerializedPlan,
    tableBaseUri: String,
    @transient canonicalScan: SparkPlan,
    scanHashCode: Int,
    commonBytes: Array[Byte],
    readsLogFiles: Boolean,
    runtimeFilters: Seq[Expression])
    extends CometLeafExec
    with CometScanWithPlanData {

  override val supportsColumnar: Boolean = true

  override val nodeName: String = "CometHudiNativeScan"

  // The task count is only known once the scan lists at execution. The native RDD is sized from
  // perPartitionData then, not from this.
  override lazy val outputPartitioning: Partitioning = UnknownPartitioning(0)

  override def sourceKey: String =
    HudiScanDataKey.key(tableBaseUri, scanHashCode, nativeOp.getPlanId)

  override def commonData: Array[Byte] = executionData._1

  override def perPartitionData: Array[Array[Byte]] = executionData._2

  override def dynamicPruningFilters: Seq[Expression] = runtimeFilters

  override def withDynamicPruningFilters(filters: Seq[Expression]): SparkPlan =
    copy(runtimeFilters = filters)

  // The native Parquet scan's metrics cover the file slices read through it, which the two slice
  // counts tell apart from the slices the Hudi reader read.
  override lazy val metrics: Map[String, SQLMetric] =
    CometMetricNode.nativeScanMetrics(sparkContext) ++
      CometMetricNode.baselineMetrics(sparkContext) ++ Map(
        "numPartitions" -> SQLMetrics.createMetric(sparkContext, "number of partitions read"),
        "numFiles" -> SQLMetrics.createMetric(sparkContext, "number of files read"),
        CometHudiNativeScanExec.PARQUET_SLICES_METRIC -> SQLMetrics.createMetric(
          sparkContext, "number of file slices read by the native Parquet scan"),
        CometHudiNativeScanExec.HUDI_READER_SLICES_METRIC -> SQLMetrics.createMetric(
          sparkContext, "number of file slices read by the Hudi reader"))

  // The execution these driver metrics were last posted under, so a scan reached both through
  // its own execution and through a fused parent posts once.
  @transient private var postedExecutionId: String = _

  /**
   * The common data and the per-partition slices, from one listing at execution, which the scan
   * keeps for every task and re-execution. Planning fixed the query instant and timeline
   * snapshot, but a file index refreshed since then (a write in the same session) lists a newer
   * snapshot, so both are taken from the file index around the listing, as the JVM read resolves
   * its instant next to its listing. A refresh during the listing lists again.
   */
  @transient private lazy val executionData: (Array[Byte], Array[Array[Byte]]) = {
    if (runtimeFilters.nonEmpty) {
      ensureSubqueriesResolved()
    }
    // Planning checked an earlier listing; these trip only when the execution listing differs in
    // a way the native scan does not read, where a wrong answer must not be returned.
    def unsupported(reason: String): Nothing = throw new IllegalStateException(
      s"The native scan cannot read the Hudi table $tableBaseUri at execution: $reason. " +
        s"Set ${HudiCometScanProvider.SCAN_ENABLED_KEY}=false to read it on the JVM.")
    val (fileIndex, format) = (originalPlan.relation.location, originalPlan.relation.fileFormat) match {
      case (index: HoodieFileIndex, format: HoodieFileGroupReaderBasedFileFormat) => (index, format)
      case _ => unsupported("the relation is not a Hudi file group read")
    }
    // Each attempt lists through a fresh copy of the scan, whose listing is not cached yet.
    def listAtOneSnapshot(attempt: Int): (String, String, Seq[PartitionDirectory]) = {
      val snapshot = HudiCometScanProvider.timelineSnapshot(fileIndex.metaClient)
      val queryTimestamp = format.getQueryTimestamp(fileIndex.metaClient)
      val partitions = prunedPartitions(originalPlan.copy())
      if (HudiCometScanProvider.timelineSnapshot(fileIndex.metaClient) == snapshot) {
        (snapshot, queryTimestamp, partitions)
      } else if (attempt < CometHudiNativeScanExec.MAX_LISTING_ATTEMPTS) {
        listAtOneSnapshot(attempt + 1)
      } else {
        unsupported(s"its timeline changed during each of $attempt listings")
      }
    }
    val (snapshot, queryTimestamp, partitions) = listAtOneSnapshot(1)
    val partitionSchema = originalPlan.relation.partitionSchema
    if (output.exists(attr => partitionSchema.fieldNames.contains(attr.name)) &&
      !HudiCometScanProvider.partitionValuesRoundTrip(partitions, partitionSchema, fileIndex, tableBaseUri)) {
      unsupported("a listed partition path parses to other values than its files hold")
    }
    val bytes = HudiCometScanProvider
      .planPartitions(session, partitions, tableBaseUri, readsLogFiles)
      .getOrElse(unsupported("it lists a file slice the native scan does not read"))
    val planned = OperatorOuterClass.HudiScanCommon.parseFrom(commonBytes)
    val common =
      if (planned.getTimelineSnapshot == snapshot &&
        planned.getOptionsMap.get(HudiCometScanProvider.AS_OF_TIMESTAMP_KEY) == queryTimestamp) {
        commonBytes
      } else {
        planned.toBuilder
          .setTimelineSnapshot(snapshot)
          .putOptions(HudiCometScanProvider.AS_OF_TIMESTAMP_KEY, queryTimestamp)
          .build()
          .toByteArray
      }
    metrics("numPartitions").set(partitions.size.toLong)
    metrics("numFiles").set(partitions.map(_.files.size.toLong).sum)
    (common, bytes)
  }

  override def sendDriverMetrics(): Unit = {
    val executionId = sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)
    if (executionId != null && executionId == postedExecutionId) {
      return
    }
    executionData
    SQLMetrics.postDriverMetricUpdates(
      sparkContext,
      executionId,
      Seq(metrics("numPartitions"), metrics("numFiles")))
    postedExecutionId = executionId
  }

  /** The partitions `scan` lists that the resolved runtime filters keep, as Spark's own scan prunes. */
  private def prunedPartitions(scan: FileSourceScanExec): Seq[PartitionDirectory] = {
    // Spark leaves the runtime filters out of the scan's listing.
    val listedPartitions = HudiCometScanProvider.selectedPartitionDirectories(scan)
    if (runtimeFilters.isEmpty) {
      listedPartitions
    } else {
      val partitionSchema = originalPlan.relation.partitionSchema
      val predicate = Predicate.create(
        runtimeFilters.reduce(And).transform { case a: AttributeReference =>
          val index = partitionSchema.indexWhere(a.name == _.name)
          BoundReference(index, partitionSchema(index).dataType, nullable = true)
        },
        Nil)
      listedPartitions.filter(p => predicate.eval(p.values))
    }
  }

  override def sparkFallback(newChildren: Seq[SparkPlan]): SparkPlan = {
    // AQE converts the pruning placeholders in runtimeFilters, not in originalPlan, so restore
    // the scan with the live filters.
    val staticFilters =
      originalPlan.partitionFilters.filterNot(_.exists(_.isInstanceOf[PlanExpression[_]]))
    val restored = originalPlan.copy(partitionFilters = staticFilters ++ runtimeFilters)
    originalPlan.logicalLink.foreach(restored.setLogicalLink)
    restored
  }

  override def doExecuteColumnar(): RDD[ColumnarBatch] = {
    sendDriverMetrics()
    val nativeMetrics = CometMetricNode.fromCometPlan(this)
    val serializedPlan = CometExec.serializeNativePlan(nativeOp)
    new CometExecRDD(
      sparkContext,
      inputRDDs = Seq.empty,
      commonByKey = Map(sourceKey -> commonData),
      perPartitionByKey = Map(sourceKey -> perPartitionData),
      serializedPlan = serializedPlan,
      planFingerprint = PlanDataInjector.planFingerprint(serializedPlan),
      defaultNumPartitions = perPartitionData.length,
      numOutputCols = output.length,
      nativeMetrics = nativeMetrics,
      subqueries = Seq.empty)
  }

  // The plan id in nativeOp only keys this node's planning data, so it is left out of equality
  // and the canonical form, which lets Spark reuse an exchange or stage over the same scan.
  override protected def doCanonicalize(): CometHudiNativeScanExec = {
    copy(
      nativeOp = nativeOp.toBuilder.setPlanId(0).build(),
      output = output.map(QueryPlan.normalizeExpressions(_, output)),
      originalPlan = null,
      serializedPlanOpt = SerializedPlan(None),
      runtimeFilters = QueryPlan.normalizePredicates(
        CometScanUtils.filterUnusedDynamicPruningExpressions(runtimeFilters),
        output))
  }

  override def stringArgs: Iterator[Any] =
    Iterator(output, tableBaseUri, runtimeFilters)

  override def equals(obj: Any): Boolean = {
    obj match {
      case other: CometHudiNativeScanExec =>
        this.output == other.output &&
        this.tableBaseUri == other.tableBaseUri &&
        this.canonicalScan == other.canonicalScan &&
        this.runtimeFilters == other.runtimeFilters &&
        this.serializedPlanOpt == other.serializedPlanOpt
      case _ => false
    }
  }

  override def hashCode(): Int =
    java.util.Objects.hash(
      output,
      tableBaseUri,
      Integer.valueOf(scanHashCode),
      runtimeFilters)
}

object CometHudiNativeScanExec {

  /** Names of the native operator's counts of the file slices each reader read. */
  val PARQUET_SLICES_METRIC = "hudi_slices_read_as_parquet"
  val HUDI_READER_SLICES_METRIC = "hudi_slices_read_by_hudi_reader"

  /** Listings tried at execution before a timeline that keeps changing fails the scan. */
  private val MAX_LISTING_ATTEMPTS = 3
}

/**
 * The key both the scan node and [[HudiPlanDataInjector]] derive, so per-partition planning data
 * lands on the right scan when a query reads the same table more than once. Comet requires the
 * key to be unique per scan node in a native plan, which the scan op's plan id provides.
 */
object HudiScanDataKey {
  def key(tableBaseUri: String, scanHashCode: Int, planId: Int): String =
    PlanDataInjector.withPlanId(s"${tableBaseUri}_$scanHashCode", planId)
}

/**
 * Packs and unpacks the `HudiScan` message in Comet's generic `ContribScan` envelope. The native
 * dispatcher routes by `type_url`, so this name is the only coupling between the JVM and native
 * sides.
 */
object HudiScanEnvelope {

  /** Contrib-owned identifier for the message, mirrored by `HUDI_SCAN_TYPE_NAME` natively. */
  val TypeUrl = "type.googleapis.com/comet.contrib.hudi.HudiScan"

  def pack(scan: OperatorOuterClass.HudiScan): OperatorOuterClass.ContribScan =
    OperatorOuterClass.ContribScan
      .newBuilder()
      .setTypeUrl(TypeUrl)
      .setValue(scan.toByteString)
      .build()

  /** Whether this operator carries a Hudi scan (and not another contrib's). */
  def matches(op: Operator): Boolean =
    op.hasContribScan && op.getContribScan.getTypeUrl == TypeUrl

  /** Callers must check `matches` first. */
  def unpack(op: Operator): OperatorOuterClass.HudiScan =
    OperatorOuterClass.HudiScan.parseFrom(op.getContribScan.getValue)
}

/**
 * Splices a Hudi scan's planning data into the serialized native plan: the common block (table
 * URI, options, schema) once, and this partition's file slices. Registered with Comet through
 * the JDK ServiceLoader (META-INF/services), the mechanism Comet provides for out-of-tree scan
 * implementations.
 */
class HudiPlanDataInjector extends PlanDataInjector {

  override type Prepared = OperatorOuterClass.HudiScanCommon

  override val opStructCase: Operator.OpStructCase = Operator.OpStructCase.CONTRIB_SCAN

  override def canInject(op: Operator): Boolean =
    HudiScanEnvelope.matches(op) && {
      val scan = HudiScanEnvelope.unpack(op)
      scan.getFileSlicesCount == 0 && scan.hasCommon
    }

  override def getKey(op: Operator): Option[String] = {
    val common = HudiScanEnvelope.unpack(op).getCommon
    Some(HudiScanDataKey.key(common.getTableBaseUri, common.getScanHashCode, op.getPlanId))
  }

  override def prepareCommon(commonBytes: Array[Byte]): Prepared =
    OperatorOuterClass.HudiScanCommon.parseFrom(commonBytes)

  override def inject(op: Operator, common: Prepared, partitionBytes: Array[Byte]): Operator = {
    val partition = OperatorOuterClass.HudiScan.parseFrom(partitionBytes)
    op.toBuilder
      .setContribScan(HudiScanEnvelope.pack(
        OperatorOuterClass.HudiScan
          .newBuilder()
          .setCommon(common)
          .addAllFileSlices(partition.getFileSlicesList)
          .build()))
      .build()
  }
}
