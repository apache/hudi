/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi

import org.apache.hudi.HoodieConversionUtils.toScalaOption
import org.apache.hudi.common.avro.HoodieAvroUtils
import org.apache.hudi.common.config.TimestampKeyGeneratorConfig
import org.apache.hudi.common.model.HoodieRecord
import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.common.util.{StringUtils, Option => HOption}
import org.apache.hudi.keygen.{BaseKeyGenerator, CustomAvroKeyGenerator, TimestampBasedAvroKeyGenerator}
import org.apache.hudi.keygen.constant.KeyGeneratorType
import org.apache.hudi.storage.StoragePath
import org.apache.hudi.util.ExceptionWrappingIterator
import org.apache.avro.generic.GenericRecord
import org.apache.hadoop.fs.Path
import org.apache.hudi.common.table.HoodieTableConfig
import org.apache.hudi.sync.common.model.PartitionValueExtractor

import org.apache.spark.SPARK_VERSION
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.util.DateTimeUtils.getTimeZone
import org.apache.spark.sql.execution.SQLConfInjectingRDD
import org.apache.spark.sql.execution.datasources.SparkParsePartitionUtil
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{StringType, StructField, StructType}
import org.apache.spark.sql.DataFrame
import org.apache.spark.unsafe.types.UTF8String

import java.time.LocalDate
import java.time.format.{DateTimeFormatter, DateTimeParseException}
import java.util.Collections
import scala.collection.JavaConverters._
import scala.reflect.ClassTag

private[hudi] trait SparkVersionsSupport {
  def getSparkVersion: String

  def isSpark3: Boolean = getSparkVersion.startsWith("3.")
  def isSpark4: Boolean = getSparkVersion.startsWith("4.")
  def isSpark3_3: Boolean = getSparkVersion.startsWith("3.3")
  def isSpark3_4: Boolean = getSparkVersion.startsWith("3.4")
  def isSpark3_5: Boolean = getSparkVersion.startsWith("3.5")
  def isSpark4_0: Boolean = getSparkVersion.startsWith("4.0")
  def isSpark4_1: Boolean = getSparkVersion.startsWith("4.1")
  def isSpark4_2: Boolean = getSparkVersion.startsWith("4.2")
  def isSpark4_3: Boolean = getSparkVersion.startsWith("4.3")

  def gteqSpark3_3_2: Boolean = getSparkVersion >= "3.3.2"
  def gteqSpark3_4: Boolean = getSparkVersion >= "3.4"
  def gteqSpark3_5: Boolean = getSparkVersion >= "3.5"
  def gteqSpark4_0: Boolean = getSparkVersion >= "4.0"
  def gteqSpark4_1: Boolean = getSparkVersion >= "4.1"
  def gteqSpark4_2: Boolean = getSparkVersion >= "4.2"
  def gteqSpark4_3: Boolean = getSparkVersion >= "4.3"
}

object HoodieSparkUtils extends SparkAdapterSupport with SparkVersionsSupport with Logging {

  override def getSparkVersion: String = SPARK_VERSION
  val dateTimeFormatter = DateTimeFormatter.ofPattern("yyyy/MM/dd")

  def getMetaSchema: StructType = {
    StructType(HoodieRecord.HOODIE_META_COLUMNS.asScala.map(col => {
      StructField(col, StringType, nullable = true)
    }).toSeq)
  }

  /**
   * @deprecated please use other overload [[createRdd]]
   */
  @Deprecated
  def createRdd(df: DataFrame, structName: String, recordNamespace: String, reconcileToLatestSchema: Boolean,
                latestTableSchema: HOption[HoodieSchema] = HOption.empty()): RDD[GenericRecord] = {
    createRdd(df, structName, recordNamespace, toScalaOption(latestTableSchema))
  }

  def createRdd(df: DataFrame, structName: String, recordNamespace: String): RDD[GenericRecord] =
    createRdd(df, structName, recordNamespace, None)

  def createRdd(df: DataFrame, structName: String, recordNamespace: String, readerSchemaOpt: Option[HoodieSchema]): RDD[GenericRecord] = {
    val writerSchema = df.schema
    val writerHoodieSchema = HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(writerSchema, structName, recordNamespace)
    val readerHoodieSchema = readerSchemaOpt.getOrElse(writerHoodieSchema)
    // We check whether passed in reader schema is identical to writer schema to avoid costly serde loop of
    // making Spark deserialize its internal representation [[InternalRow]] into [[Row]] for subsequent conversion
    // (and back)
    val sameSchema = writerHoodieSchema.equals(readerHoodieSchema)
    val nullable = writerHoodieSchema.isNullable

    // NOTE: We're accessing toRdd here directly to avoid [[InternalRow]] to [[Row]] conversion
    //       Additionally, we have to explicitly wrap around resulting [[RDD]] into the one
    //       injecting [[SQLConf]], which by default isn't propagated by Spark to the executor(s).
    //       [[SQLConf]] is required by [[AvroSerializer]]
    injectSQLConf(df.queryExecution.toRdd.mapPartitions (rows => {
      if (rows.isEmpty) {
        Iterator.empty
      } else {
        val transform: GenericRecord => GenericRecord =
          if (sameSchema) identity
          else {
            HoodieAvroUtils.rewriteRecordDeep(_, readerHoodieSchema.toAvroSchema)
          }

        // Since caller might request to get records in a different ("evolved") schema, we will be rewriting from
        // existing Writer's schema into Reader's (avro) schema
        val convert = AvroConversionUtils.createInternalRowToAvroConverter(writerSchema, writerHoodieSchema, nullable = nullable)

        rows.map { ir => transform(convert(ir)) }
      }
    }, preservesPartitioning = true), SQLConf.get)
  }

  def injectSQLConf[T: ClassTag](rdd: RDD[T], conf: SQLConf): RDD[T] =
    new SQLConfInjectingRDD(rdd, conf)

  def maybeWrapDataFrameWithException(df: DataFrame, exceptionClass: String, msg: String, shouldWrap: Boolean): DataFrame = {
    if (shouldWrap) {
      sparkAdapter.getUnsafeUtils.createDataFrameFromRDD(df.sparkSession, injectSQLConf(df.queryExecution.toRdd.mapPartitions {
        rows => new ExceptionWrappingIterator[InternalRow](rows, exceptionClass, msg)
      }, SQLConf.get), df.schema)
    } else {
      df
    }
  }

  def safeCreateRDD(df: DataFrame, structName: String, recordNamespace: String, reconcileToLatestSchema: Boolean,
                    latestTableSchema: HOption[HoodieSchema] = HOption.empty()):
  Tuple2[RDD[GenericRecord], RDD[String]] = {
    var latestTableSchemaConverted: Option[HoodieSchema] = None

    if (latestTableSchema.isPresent && reconcileToLatestSchema) {
      latestTableSchemaConverted = Some(latestTableSchema.get())
    } else {
      // cases when users want to use latestTableSchema but have not turned on reconcileToLatestSchema explicitly
      // for example, when using a Transformer implementation to transform source RDD to target RDD
      latestTableSchemaConverted = if (latestTableSchema.isPresent) Some(latestTableSchema.get()) else None
    }
    safeCreateRDD(df, structName, recordNamespace, latestTableSchemaConverted);
  }

  def safeCreateRDD(df: DataFrame, structName: String, recordNamespace: String, readerSchemaOpt: Option[HoodieSchema]):
  Tuple2[RDD[GenericRecord], RDD[String]] = {
    val writerSchema = df.schema
    val writerHoodieSchema = HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(writerSchema, structName, recordNamespace)
    val readerHoodieSchema = readerSchemaOpt.getOrElse(writerHoodieSchema)
    // We check whether passed in reader schema is identical to writer schema to avoid costly serde loop of
    // making Spark deserialize its internal representation [[InternalRow]] into [[Row]] for subsequent conversion
    // (and back)
    val sameSchema = writerHoodieSchema.equals(readerHoodieSchema)
    val nullable = writerHoodieSchema.isNullable

    // NOTE: We're accessing toRdd here directly to avoid [[InternalRow]] to [[Row]] conversion
    if (!sameSchema) {
      val rdds: RDD[Either[GenericRecord, InternalRow]] = df.queryExecution.toRdd.mapPartitions { rows =>
        if (rows.isEmpty) {
          Iterator.empty
        } else {
          val convert = AvroConversionUtils.createInternalRowToAvroConverter(writerSchema, writerHoodieSchema, nullable = nullable)
          val transform: InternalRow => Either[GenericRecord, InternalRow] = internalRow => try {
            Left(HoodieAvroUtils.rewriteRecordDeep(convert(internalRow), readerHoodieSchema.toAvroSchema, true))
          } catch {
            case _: Throwable =>
              Right(internalRow)
          }
          rows.map(transform)
        }
      }

      val rowDeserializer = getCatalystRowSerDe(writerSchema)
      val errorRDD = df.sparkSession.createDataFrame(
        rdds.filter(_.isRight).map(_.right.get).map(ir => rowDeserializer.deserializeRow(ir)), writerSchema)

      // going to follow up on improving performance of separating out events
      (rdds.filter(_.isLeft).map(_.left.get), errorRDD.toJSON.rdd)
    } else {
      val rdd = df.queryExecution.toRdd.mapPartitions { rows =>
        if (rows.isEmpty) {
          Iterator.empty
        } else {
          val convert = AvroConversionUtils.createInternalRowToAvroConverter(writerSchema, writerHoodieSchema, nullable = nullable)
          rows.map(convert)
        }
      }
      (rdd, df.sparkSession.sparkContext.emptyRDD[String])
    }
  }

  /**
   * Rerwite the record into the target schema.
   * Return tuple of rewritten records and records that could not be converted
   */
  def safeRewriteRDD(df: RDD[GenericRecord], serializedTargetSchema: String): Tuple2[RDD[GenericRecord], RDD[String]] = {
    val rdds: RDD[Either[GenericRecord, String]] = df.mapPartitions { recs =>
      if (recs.isEmpty) {
        Iterator.empty
      } else {
        val schema = HoodieSchema.parse(serializedTargetSchema)
        val transform: GenericRecord => Either[GenericRecord, String] = record => try {
          Left(HoodieAvroUtils.rewriteRecordDeep(record, schema.toAvroSchema, true))
        } catch {
          case _: Throwable => Right(HoodieAvroUtils.safeAvroToJsonString(record))
        }
        recs.map(transform)
      }
    }
    (rdds.filter(_.isLeft).map(_.left.get), rdds.filter(_.isRight).map(_.right.get))
  }

  def getCatalystRowSerDe(structType: StructType): SparkRowSerDe = {
    new SparkRowSerDe(sparkAdapter.getCatalystExpressionUtils.getEncoder(structType))
  }

  def parsePartitionColumnValues(partitionColumns: Array[String],
                                 partitionPath: String,
                                 tableBasePath: StoragePath,
                                 tableSchema: StructType,
                                 tableConfig: HoodieTableConfig,
                                 timeZoneId: String,
                                 shouldValidatePartitionColumns: Boolean,
                                 usePartitionValueExtractorOnRead: Boolean): Array[Object] = {
    val keyGeneratorClass = KeyGeneratorType.getKeyGeneratorClassName(tableConfig)
    val timestampKeyGeneratorType = tableConfig.propsMap().get(TimestampKeyGeneratorConfig.TIMESTAMP_TYPE_FIELD.key())
    val partitionValueExtractorClass = tableConfig.getPartitionExtractorClass.orElse("")

    if (null != keyGeneratorClass
      && null != timestampKeyGeneratorType
      && keyGeneratorClass.equals(KeyGeneratorType.TIMESTAMP.getClassName)
      && !timestampKeyGeneratorType.matches(TimestampBasedAvroKeyGenerator.TimestampType.DATE_STRING.toString)) {
      // For TIMESTAMP key generator when TYPE is not DATE_STRING (like SCALAR, UNIX_TIMESTAMP, EPOCHMILLISECONDS, etc.),
      // we couldn't reconstruct initial partition column values from partition paths due to lost data after formatting.
      // But the output for these cases is in a string format, so we can pass partitionPath as UTF8String
      Array.fill(partitionColumns.length)(UTF8String.fromString(partitionPath))
    } else if (usePartitionValueExtractorOnRead && !StringUtils.isNullOrEmpty(partitionValueExtractorClass)) {
      val epochMicrosTimestampColumns =
        getEpochMicrosTimestampPartitionColumns(tableConfig, keyGeneratorClass, partitionColumns)
      parsePartitionValuesBasedOnPartitionValueExtractor(partitionValueExtractorClass, partitionPath,
        partitionColumns, tableSchema, timeZoneId, epochMicrosTimestampColumns)
    } else {
      val epochMicrosTimestampColumns =
        getEpochMicrosTimestampPartitionColumns(tableConfig, keyGeneratorClass, partitionColumns)
      doParsePartitionColumnValuesInternal(partitionColumns, partitionPath, tableBasePath, tableSchema, timeZoneId,
        shouldValidatePartitionColumns, tableConfig.getSlashSeparatedDatePartitioning, epochMicrosTimestampColumns)
    }
  }

  /**
   * Returns the partition columns whose `TimestampType` path values may be written as raw epoch
   * microseconds by Hudi's Avro key generators (when consistent logical timestamps are disabled).
   *
   * Only built-in key generators that write raw field values directly (`Simple*`, `Complex*`, and
   * `:simple` fields of `Custom*`) can produce epoch-microsecond strings. Formatted timestamp
   * generators (`TimestampBased*`, `:timestamp` fields of `Custom*`), legacy `Custom*` tables
   * without persisted field types, and user-provided or unspecified key generators are excluded
   * so formatted year directories such as `2023` stay on Spark's standard timestamp cast path.
   */
  private[hudi] def getEpochMicrosTimestampPartitionColumns(tableConfig: HoodieTableConfig,
                                                            partitionColumns: Array[String]): Set[String] = {
    if (tableConfig == null || partitionColumns.isEmpty) {
      Set.empty
    } else {
      getEpochMicrosTimestampPartitionColumns(tableConfig, KeyGeneratorType.getKeyGeneratorClassName(tableConfig), partitionColumns)
    }
  }

  private def getEpochMicrosTimestampPartitionColumns(tableConfig: HoodieTableConfig,
                                                      keyGeneratorClass: String,
                                                      partitionColumns: Array[String]): Set[String] = {
    if (StringUtils.isNullOrEmpty(keyGeneratorClass) || partitionColumns.isEmpty) {
      Set.empty
    } else {
      KeyGeneratorType.fromClassName(keyGeneratorClass) match {
        case KeyGeneratorType.SIMPLE
             | KeyGeneratorType.SIMPLE_AVRO
             | KeyGeneratorType.COMPLEX
             | KeyGeneratorType.COMPLEX_AVRO =>
          partitionColumns.toSet
        case KeyGeneratorType.CUSTOM
             | KeyGeneratorType.CUSTOM_AVRO =>
          HoodieTableConfig.getPartitionFieldsForKeyGenerator(tableConfig)
            .orElse(Collections.emptyList())
            .asScala
            .flatMap { rawField =>
              val parts = rawField.trim.split(BaseKeyGenerator.CUSTOM_KEY_GENERATOR_SPLIT_REGEX)
              if (parts.length == 2
                && parts(0).trim.nonEmpty
                && CustomAvroKeyGenerator.PartitionKeyType.SIMPLE.name.equalsIgnoreCase(parts(1).trim)) {
                Some(parts(0).trim)
              } else {
                None
              }
            }.toSet
        case _ =>
          Set.empty
      }
    }
  }

  /**
   * Parses partition values from partition path using a custom PartitionValueExtractor.
   *
   * @param partitionValueExtractorClass Fully qualified class name of the PartitionValueExtractor implementation
   * @param partitionPath The partition path to extract values from
   * @param partitionColumns Array of partition column names
   * @param tableSchema The schema of the table
   * @return Array of partition values as Objects, properly typed according to the schema
   */
  private def parsePartitionValuesBasedOnPartitionValueExtractor(
      partitionValueExtractorClass: String,
      partitionPath: String,
      partitionColumns: Array[String],
      tableSchema: StructType,
      timeZoneId: String,
      epochMicrosTimestampColumns: Set[String]): Array[Object] = {
    try {
      val partitionValueExtractor = Class.forName(partitionValueExtractorClass)
        .getDeclaredConstructor()
        .newInstance()
        .asInstanceOf[PartitionValueExtractor]
      val partitionValues = partitionValueExtractor.extractPartitionValuesInPath(partitionPath).asScala.toArray
      val partitionSchema = buildPartitionSchemaForNestedFields(tableSchema, partitionColumns)
      val typedValues = partitionValues.zip(partitionSchema.fields).map { case (stringValue, field) =>
        castStringToType(stringValue, field.dataType, timeZoneId, epochMicrosTimestampColumns.contains(field.name))
      }
      typedValues.map(_.asInstanceOf[Object])
    } catch {
      case e: Exception =>
        throw new RuntimeException(s"Failed to extract partition value using $partitionValueExtractorClass class", e)
    }
  }

  def doParsePartitionColumnValues(partitionColumns: Array[String],
                                   partitionPath: String,
                                   basePath: StoragePath,
                                   schema: StructType,
                                   timeZoneId: String,
                                   shouldValidatePartitionCols: Boolean,
                                   slashSeparatedDatePartitioning: Boolean): Array[Object] =
    doParsePartitionColumnValuesInternal(partitionColumns, partitionPath, basePath, schema, timeZoneId,
      shouldValidatePartitionCols, slashSeparatedDatePartitioning, Set.empty)

  def doParsePartitionColumnValues(partitionColumns: Array[String],
                                   partitionPath: String,
                                   basePath: StoragePath,
                                   schema: StructType,
                                   tableConfig: HoodieTableConfig,
                                   timeZoneId: String,
                                   shouldValidatePartitionCols: Boolean,
                                   slashSeparatedDatePartitioning: Boolean): Array[Object] =
    doParsePartitionColumnValuesInternal(partitionColumns, partitionPath, basePath, schema, timeZoneId,
      shouldValidatePartitionCols, slashSeparatedDatePartitioning,
      getEpochMicrosTimestampPartitionColumns(tableConfig, partitionColumns))

  private def doParsePartitionColumnValuesInternal(partitionColumns: Array[String],
                                                   partitionPath: String,
                                                   basePath: StoragePath,
                                                   schema: StructType,
                                                   timeZoneId: String,
                                                   shouldValidatePartitionCols: Boolean,
                                                   slashSeparatedDatePartitioning: Boolean,
                                                   epochMicrosTimestampColumns: Set[String]): Array[Object] = {
    if (partitionColumns.length == 0) {
      // This is a non-partitioned table
      Array.empty
    } else {
      val partitionFragments = partitionPath.split(StoragePath.SEPARATOR)
      if (partitionFragments.length != partitionColumns.length) {
        if (partitionColumns.length == 1) {
          // If the partition column size is not equal to the partition fragment size
          // and the partition column size is 1, we map the whole partition path
          // to the partition column which can benefit from the partition prune.
          val prefix = s"${partitionColumns.head}="
          val partitionValue = if (partitionPath.startsWith(prefix)) {
            // support hive style partition path
            partitionPath.substring(prefix.length)
          } else if (slashSeparatedDatePartitioning) {
            partitionPath.replace('/', '-')
          } else {
            partitionPath
          }
          val partitionSchema = buildPartitionSchemaForNestedFields(schema, partitionColumns)
          val typedValue = if (partitionSchema.fields.nonEmpty) {
            val field = partitionSchema.fields.head
            castStringToType(partitionValue, field.dataType, timeZoneId,
              epochMicrosTimestampColumns.contains(field.name))
          } else {
            UTF8String.fromString(partitionValue)
          }
          Array(typedValue.asInstanceOf[Object])
        } else {
          val prefix = s"${partitionColumns.head}="
          if (partitionPath.startsWith(prefix)) {
            val partitionValues = splitHiveSlashPartitions(partitionFragments, partitionColumns.length)
            val partitionSchema = buildPartitionSchemaForNestedFields(schema, partitionColumns)
            val typedValues = partitionValues.zip(partitionSchema.fields).map { case (stringValue, field) =>
              castStringToType(stringValue, field.dataType, timeZoneId,
                epochMicrosTimestampColumns.contains(field.name))
            }
            typedValues.map(_.asInstanceOf[Object])
          } else {
            // If the partition column size is not equal to the partition fragments size
            // and the partition column size > 1, we do not know how to map the partition
            // fragments to the partition columns and therefore return an empty tuple. We don't
            // fail outright so that in some cases we can fallback to reading the table as non-partitioned
            // one
            logWarning(s"Failed to parse partition values: found partition fragments" +
              s" (${partitionFragments.mkString(",")}) are not aligned with expected partition columns" +
              s" (${partitionColumns.mkString(",")})")
            Array.empty
          }
        }
      } else {
        // If partitionSeqs.length == partitionSchema.fields.length
        // Append partition name to the partition value if the
        // HIVE_STYLE_PARTITIONING is disable.
        // e.g. convert "/xx/xx/2021/02" to "/xx/xx/year=2021/month=02"
        val partitionWithName =
        partitionFragments.zip(partitionColumns).map {
          case (partition, columnName) =>
            if (partition.indexOf("=") == -1) {
              s"${columnName}=$partition"
            } else {
              partition
            }
        }.mkString(StoragePath.SEPARATOR)

        val pathWithPartitionName = new StoragePath(basePath, partitionWithName)
        val partitionSchema = buildPartitionSchemaForNestedFields(schema, partitionColumns)
        val partitionValues = parsePartitionPath(pathWithPartitionName, partitionSchema, timeZoneId,
          basePath, shouldValidatePartitionCols, epochMicrosTimestampColumns)
        partitionValues.map(_.asInstanceOf[Object]).toArray
      }
    }
  }

  private def parsePartitionPath(partitionPath: StoragePath, partitionSchema: StructType, timeZoneId: String,
                                 basePath: StoragePath, shouldValidatePartitionCols: Boolean,
                                 epochMicrosTimestampColumns: Set[String]): Seq[Any] = {
    val partitionDataTypes = partitionSchema.map(f => f.name -> f.dataType).toMap
    SparkParsePartitionUtil.parsePartition(
      new Path(partitionPath.toUri),
      typeInference = false,
      Set(new Path(basePath.toUri)),
      partitionDataTypes,
      getTimeZone(timeZoneId),
      shouldValidatePartitionCols,
      epochMicrosTimestampColumns
    ).toSeq(partitionSchema)
  }

  def buildPartitionSchemaForNestedFields(schema: StructType, partitionColumns: Array[String]): StructType = {
    val partitionFields = partitionColumns.flatMap { partitionCol =>
      extractNestedField(schema, partitionCol)
    }
    StructType(partitionFields)
  }

  private def extractNestedField(schema: StructType, fieldPath: String): Option[StructField] = {
    val pathParts = fieldPath.split("\\.")

    def traverseSchema(currentSchema: StructType, remainingPath: List[String], originalFieldName: String): Option[StructField] = {
      remainingPath match {
        case Nil => None
        case head :: Nil =>
          currentSchema.fields.find(_.name == head).map { field =>
            StructField(originalFieldName, field.dataType, field.nullable, field.metadata)
          }
        case head :: tail =>
          currentSchema.fields.find(_.name == head) match {
            case Some(StructField(_, structType: StructType, _, _)) =>
              traverseSchema(structType, tail, originalFieldName)
            case _ => None
          }
      }
    }
    traverseSchema(schema, pathParts.toList, fieldPath)
  }

  /**
   * Converts a raw partition-path value into the Catalyst-internal representation of
   * {@code dataType}, so that it can be held in the [[InternalRow]] of partition values.
   *
   * NOTE: This delegates to the very same [[SparkParsePartitionUtil#castPartValueToDesiredType]]
   *       backing [[parsePartitionPath]], so that a partition value parsed through this (fallback)
   *       flow is identical to the one parsed when the partition fragments line up with the
   *       partition columns. Rolling our own conversion here previously handed back values in the
   *       external representation ([[UTF8String]] for date/timestamp, [[java.math.BigDecimal]] for
   *       decimal), which blows up with a [[ClassCastException]] as soon as Spark reads the
   *       partition row.
   */
  def castStringToType(value: String, dataType: org.apache.spark.sql.types.DataType): Any =
    castStringToType(value, dataType, SQLConf.get.sessionLocalTimeZone)

  def castStringToType(value: String,
                       dataType: org.apache.spark.sql.types.DataType,
                       timeZoneId: String): Any =
    castStringToType(value, dataType, timeZoneId, parseEpochMicrosTimestamp = false)

  def castStringToType(value: String,
                       dataType: org.apache.spark.sql.types.DataType,
                       timeZoneId: String,
                       parseEpochMicrosTimestamp: Boolean): Any = {
    try {
      SparkParsePartitionUtil.castPartValueToDesiredType(
        dataType, value, getTimeZone(timeZoneId).toZoneId, parseEpochMicrosTimestamp)
    } catch {
      case _: Exception =>
        // NOTE: A partition path that cannot be converted is left in its string representation,
        //       preserving the long-standing lenient behavior for malformed paths
        logWarning(s"Error converting '$value' to $dataType, keeping as string")
        UTF8String.fromString(value)
    }
  }

  def splitHiveSlashPartitions(partitionFragments: Array[String], nPartitions: Int): Array[String] = {
    val partitionVals = new Array[String](nPartitions)
    var index = 0
    var first = true
    for (fragment <- partitionFragments) {
      if (fragment.contains("=")) {
        if (first) {
          first = false
        } else {
          index += 1
        }
        partitionVals(index) = fragment.substring(fragment.indexOf("=") + 1)

      } else {
        partitionVals(index) += StoragePath.SEPARATOR + fragment
      }
    }
    return partitionVals
  }
}
