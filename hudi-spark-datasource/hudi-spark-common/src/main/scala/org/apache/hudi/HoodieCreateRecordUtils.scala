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

import org.apache.hudi.DataSourceWriteOptions.{INSERT_DROP_DUPS, SPARK_SQL_WRITES_PREPPED_MOVES_RECORDS_KEY}
import org.apache.hudi.common.avro.{AvroRecordContext, HoodieAvroUtils}
import org.apache.hudi.common.config.{RecordMergeMode, TypedProperties}
import org.apache.hudi.common.fs.FSUtils
import org.apache.hudi.common.model._
import org.apache.hudi.common.schema.{HoodieSchema, HoodieSchemaCache}
import org.apache.hudi.common.table.HoodieTableConfig
import org.apache.hudi.common.table.read.DeleteContext
import org.apache.hudi.common.util.{ConfigUtils, HoodieRecordUtils, Option => HOption, OrderingValues}
import org.apache.hudi.config.HoodieWriteConfig
import org.apache.hudi.keygen.{BaseKeyGenerator, KeyGenUtils, SparkKeyGeneratorInterface}
import org.apache.hudi.keygen.constant.KeyGeneratorOptions
import org.apache.hudi.keygen.factory.HoodieSparkKeyGeneratorFactory
import org.apache.hudi.util.JFunction

import org.apache.avro.generic.GenericRecord
import org.apache.spark.TaskContext
import org.apache.spark.api.java.JavaRDD
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, HoodieInternalRowUtils}
import org.apache.spark.sql.HoodieInternalRowUtils.getCachedUnsafeRowWriter
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.types.StructType
import org.slf4j.LoggerFactory

import scala.collection.JavaConverters._

/** Utility class for converting dataframe into RDD[HoodieRecord]. */
object HoodieCreateRecordUtils {
  private val log = LoggerFactory.getLogger(getClass)

  case class createHoodieRecordRddArgs(df: DataFrame,
                                       config: HoodieWriteConfig,
                                       parameters: Map[String, String],
                                       recordName: String,
                                       recordNameSpace: String,
                                       writerSchema: HoodieSchema,
                                       dataFileSchema: HoodieSchema,
                                       operation: WriteOperationType,
                                       instantTime: String,
                                       preppedSparkSqlWrites: Boolean,
                                       preppedSparkSqlMergeInto: Boolean,
                                       preppedWriteOperation: Boolean,
                                       tableConfig: HoodieTableConfig)

  def createHoodieRecordRdd(args: createHoodieRecordRddArgs) = {
    val df = args.df
    val config = args.config
    // A global record level index keys an entry by the record key alone, so the insert of a moved record replaces it,
    // while a partitioned one keys it by the partition too, so the delete of the move removes the old partition's entry
    val ignoreIndexUpdateOfMoveDelete = !config.isRecordLevelIndexEnabled
    val parameters = args.parameters
    val recordName = args.recordName
    val recordNameSpace = args.recordNameSpace
    val writerSchema = args.writerSchema
    val dataFileSchema = args.dataFileSchema
    val operation = args.operation
    val instantTime = args.instantTime
    val preppedSparkSqlWrites = args.preppedSparkSqlWrites
    val preppedSparkSqlMergeInto = args.preppedSparkSqlMergeInto
    val preppedWriteOperation = args.preppedWriteOperation
    val orderingFields = args.tableConfig.getOrderingFields
    val recordMergeMode = args.tableConfig.getRecordMergeMode
    val payloadClass = config.getPayloadClass
    // Ordering values are not required for COMMIT_TIME_ORDERING or OverwriteWithLatestAvroPayload.
    // Table version 6 may not have a merge mode set, so the payload class check is still needed.
    val requiresOrderingValue = !((recordMergeMode == RecordMergeMode.COMMIT_TIME_ORDERING)
      || classOf[OverwriteWithLatestAvroPayload].getName.equals(payloadClass))
    val consistentLogicalTimestampEnabled = parameters.getOrElse(
      DataSourceWriteOptions.KEYGENERATOR_CONSISTENT_LOGICAL_TIMESTAMP_ENABLED.key(),
      DataSourceWriteOptions.KEYGENERATOR_CONSISTENT_LOGICAL_TIMESTAMP_ENABLED.defaultValue()).toBoolean
    // Picked once rather than branching per record: requiresOrderingValue is fixed for the write.
    val orderingValueOf = orderingValueExtractor(orderingFields, consistentLogicalTimestampEnabled, requiresOrderingValue)

    val shouldDropPartitionColumns = config.getBoolean(DataSourceWriteOptions.DROP_PARTITION_COLUMNS)
    val recordType = config.getRecordMerger.getRecordType
    val autoGenerateRecordKeys: Boolean = !parameters.asJava.containsKey(KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key())

    var shouldCombine = false
    if (preppedWriteOperation && !preppedSparkSqlWrites && !preppedSparkSqlMergeInto) {// prepped pk less via spark-ds
      shouldCombine = false
    } else {
      shouldCombine = if (!preppedSparkSqlWrites && WriteOperationType.isInsert(operation)) {
        parameters(INSERT_DROP_DUPS.key()).toBoolean ||
          parameters.getOrElse(
            HoodieWriteConfig.COMBINE_BEFORE_INSERT.key(),
            HoodieWriteConfig.COMBINE_BEFORE_INSERT.defaultValue()
          ).toBoolean
      } else if (!preppedSparkSqlWrites && WriteOperationType.isUpsert(operation)) {
        parameters.getOrElse(
          HoodieWriteConfig.COMBINE_BEFORE_UPSERT.key(),
          HoodieWriteConfig.COMBINE_BEFORE_UPSERT.defaultValue()
        ).toBoolean
      } else {
        !preppedSparkSqlWrites
      }
    }
    // A prepped record of a Spark SQL write that may hold other partition values than the partition it was read
    // from is moved to the partition the key generator gives it
    val movesPreppedRecords = preppedSparkSqlWrites &&
      parameters.getOrElse(SPARK_SQL_WRITES_PREPPED_MOVES_RECORDS_KEY, "false").toBoolean
    // we can skip key generator for prepped flow
    val usePreppedInsteadOfKeyGen = (preppedSparkSqlWrites || preppedWriteOperation) && !movesPreppedRecords

    // NOTE: Avro's [[Schema]] can't be effectively serialized by JVM native serialization framework
    //       (due to containing cyclic refs), therefore we have to convert it to string before
    //       passing onto the Executor
    val dataFileSchemaStr = dataFileSchema.toString

    log.debug(s"Creating HoodieRecords (as $recordType)")

    recordType match {
      case HoodieRecord.HoodieRecordType.AVRO =>
        // avroRecords will contain meta fields when isPrepped is true.
        val avroRecords: RDD[GenericRecord] = HoodieSparkUtils.createRdd(df, recordName, recordNameSpace, Some(writerSchema))

        avroRecords.mapPartitions(it => {
          val sparkPartitionId = TaskContext.getPartitionId()
          val keyGenProps = KeyGenUtils.withComplexKeyGenEncoding(TypedProperties.copy(config.getProps), args.tableConfig)
          if (autoGenerateRecordKeys) {
            keyGenProps.setProperty(KeyGenUtils.RECORD_KEY_GEN_PARTITION_ID_CONFIG, String.valueOf(sparkPartitionId))
            keyGenProps.setProperty(KeyGenUtils.RECORD_KEY_GEN_INSTANT_TIME_CONFIG, instantTime)
          }
          val keyGenerator : Option[BaseKeyGenerator] = if (usePreppedInsteadOfKeyGen) None else Some(HoodieSparkKeyGeneratorFactory.createKeyGenerator(keyGenProps).asInstanceOf[BaseKeyGenerator])
          val dataFileSchema = HoodieSchema.parse(dataFileSchemaStr)
          val mergeProps = ConfigUtils.getMergeProps(config.getProps, args.tableConfig)
          val deleteContext = new DeleteContext(mergeProps, writerSchema).withReaderSchema(writerSchema);

          // handle dropping partition columns
          it.flatMap { avroRec =>
            val isDelete: Boolean = AvroRecordContext.getFieldAccessorInstance.isDeleteRecord(avroRec, deleteContext)
            val (readKey: HoodieKey, readLocation: HOption[HoodieRecordLocation]) = HoodieCreateRecordUtils.getHoodieKeyAndMaybeLocationFromAvroRecord(keyGenerator, avroRec,
              preppedSparkSqlWrites || preppedWriteOperation, preppedSparkSqlWrites || preppedWriteOperation || preppedSparkSqlMergeInto)
            val movedTo = if (movesPreppedRecords && !isDelete) {
              Some(keyGenerator.get.getPartitionPath(avroRec)).filter(_ != readKey.getPartitionPath)
            } else {
              None
            }
            val hoodieKey = movedTo.map(new HoodieKey(readKey.getRecordKey, _)).getOrElse(readKey)
            val recordLocation = if (movedTo.isDefined) HOption.empty[HoodieRecordLocation]() else readLocation
            val avroRecWithoutMeta: GenericRecord = if (preppedSparkSqlWrites || preppedSparkSqlMergeInto || preppedWriteOperation) {
              HoodieAvroUtils.rewriteRecord(avroRec, org.apache.hudi.common.schema.HoodieSchemaUtils.removeMetadataFields(dataFileSchema).toAvroSchema)
            } else {
              avroRec
            }

            val processedRecord = if (shouldDropPartitionColumns) {
              HoodieAvroUtils.rewriteRecord(avroRecWithoutMeta, dataFileSchema.getAvroSchema)
            } else {
              avroRecWithoutMeta
            }
            val hoodieRecord = if (shouldCombine && !orderingFields.isEmpty) {
              val orderingVal = orderingValueOf(avroRec, hoodieKey.getRecordKey)
              HoodieRecordUtils.createHoodieRecord(processedRecord, orderingVal, hoodieKey,
                config.getPayloadClass, null, recordLocation, isDelete)
            } else {
              HoodieRecordUtils.createHoodieRecord(processedRecord, hoodieKey,
                config.getPayloadClass, recordLocation, isDelete)
            }
            if (movedTo.isDefined) {
              val deleteRecord = HoodieRecordUtils.generateEmptyAvroRecord(readKey, OrderingValues.getDefault, config.getPayloadClass, null)
              deleteRecord.setIgnoreIndexUpdate(ignoreIndexUpdateOfMoveDelete)
              if (readLocation.isPresent) {
                deleteRecord.setCurrentLocation(readLocation.get)
              }
              Iterator[HoodieRecord[_]](deleteRecord, hoodieRecord)
            } else {
              Iterator[HoodieRecord[_]](hoodieRecord)
            }
          }
        }).toJavaRDD()

      case HoodieRecord.HoodieRecordType.SPARK =>
        val dataFileSchema = HoodieSchemaCache.intern(HoodieSchema.parse(dataFileSchemaStr))
        val dataFileStructType = HoodieInternalRowUtils.getCachedSchema(dataFileSchema)
        val writerStructType = HoodieInternalRowUtils.getCachedSchema(HoodieSchemaCache.intern(writerSchema))
        val sourceStructType = df.schema

        df.queryExecution.toRdd.mapPartitions { it =>
          val sparkPartitionId = TaskContext.getPartitionId()
          val keyGenProps = KeyGenUtils.withComplexKeyGenEncoding(TypedProperties.copy(config.getProps), args.tableConfig)
          if (autoGenerateRecordKeys) {
            keyGenProps.setProperty(KeyGenUtils.RECORD_KEY_GEN_PARTITION_ID_CONFIG, String.valueOf(sparkPartitionId))
            keyGenProps.setProperty(KeyGenUtils.RECORD_KEY_GEN_INSTANT_TIME_CONFIG, instantTime)
          }
          val sparkKeyGenerator : Option[SparkKeyGeneratorInterface] = if (usePreppedInsteadOfKeyGen) None else Some(HoodieSparkKeyGeneratorFactory.createKeyGenerator(keyGenProps).asInstanceOf[SparkKeyGeneratorInterface])
          val targetStructType = if (shouldDropPartitionColumns) dataFileStructType else writerStructType
          val finalStructType = if (preppedSparkSqlWrites || preppedWriteOperation) {
            val fieldsToExclude = HoodieRecord.HOODIE_META_COLUMNS_WITH_OPERATION.toArray()
            StructType(targetStructType.fields.filterNot(field => fieldsToExclude.contains(field.name)))
          } else {
            targetStructType
          }
          // NOTE: To make sure we properly transform records
          val finalStructTypeRowWriter = getCachedUnsafeRowWriter(sourceStructType, finalStructType)

          it.flatMap { sourceRow =>
            val (readKey: HoodieKey, readLocation: Option[HoodieRecordLocation]) =
              HoodieCreateRecordUtils.getHoodieKeyAndMayBeLocationFromSparkRecord(sparkKeyGenerator, sourceRow, sourceStructType,
                preppedSparkSqlWrites || preppedWriteOperation, preppedSparkSqlWrites || preppedWriteOperation || preppedSparkSqlMergeInto)
            val movedTo = if (movesPreppedRecords) {
              Some(sparkKeyGenerator.get.getPartitionPath(sourceRow, sourceStructType).toString).filter(_ != readKey.getPartitionPath)
            } else {
              None
            }
            val key = movedTo.map(new HoodieKey(readKey.getRecordKey, _)).getOrElse(readKey)
            val recordLocation = if (movedTo.isDefined) None else readLocation
            val targetRow = finalStructTypeRowWriter(sourceRow)
            val hoodieSparkRecord = new HoodieSparkRecord(key, targetRow, dataFileStructType, false)
            if (recordLocation.isDefined) {
              hoodieSparkRecord.setCurrentLocation(recordLocation.get)
            }
            if (movedTo.isDefined) {
              val deleteRecord = new HoodieEmptyRecord[InternalRow](readKey, HoodieRecord.HoodieRecordType.SPARK)
              deleteRecord.setIgnoreIndexUpdate(ignoreIndexUpdateOfMoveDelete)
              readLocation.foreach(deleteRecord.setCurrentLocation)
              Iterator[HoodieRecord[_]](deleteRecord, hoodieSparkRecord)
            } else {
              Iterator[HoodieRecord[_]](hoodieSparkRecord)
            }
          }
        }.toJavaRDD().asInstanceOf[JavaRDD[HoodieRecord[_]]]
    }
  }

  def getHoodieKeyAndMaybeLocationFromAvroRecord(keyGenerator: Option[BaseKeyGenerator], avroRec: GenericRecord,
                                                 useMetaFieldsForRecordKeyAndPartition: Boolean, fetchRecordLocationFromMetaFields: Boolean):
  (HoodieKey, HOption[HoodieRecordLocation]) = {
    //use keygen for sqlMergeIntoPrepped recordKey and partitionPath because the keygenerator handles
    //fetching from the meta fields if they are populated and otherwise doing keygen
    val recordKey = if (useMetaFieldsForRecordKeyAndPartition) {
      avroRec.get(HoodieRecord.RECORD_KEY_METADATA_FIELD).toString
    } else {
      keyGenerator.get.getRecordKey(avroRec)
    }

    val partitionPath = if (useMetaFieldsForRecordKeyAndPartition) {
      avroRec.get(HoodieRecord.PARTITION_PATH_METADATA_FIELD).toString
    } else {
      keyGenerator.get.getPartitionPath(avroRec)
    }

    val hoodieKey = new HoodieKey(recordKey, partitionPath)
    val instantTime: Option[String] = if (fetchRecordLocationFromMetaFields) {
      Option(avroRec.get(HoodieRecord.COMMIT_TIME_METADATA_FIELD)).map(_.toString)
    }
    else {
      None
    }
    val fileName: Option[String] = if (fetchRecordLocationFromMetaFields) {
      Option(avroRec.get(HoodieRecord.FILENAME_METADATA_FIELD)).map(_.toString)
    }
    else {
      None
    }
    val recordLocation: HOption[HoodieRecordLocation] = if (instantTime.isDefined && fileName.isDefined) {
      val fileId = FSUtils.getFileId(fileName.get)
      HOption.of(new HoodieRecordLocation(instantTime.get, fileId))
    } else {
      HOption.empty()
    }
    (hoodieKey, recordLocation)
  }

  def getHoodieKeyAndMayBeLocationFromSparkRecord(sparkKeyGenerator: Option[SparkKeyGeneratorInterface],
                                                  sourceRow: InternalRow, schema: StructType,
                                                  useMetaFieldsForRecordKeyAndPartition: Boolean,
                                                  fetchRecordLocationFromMetaFields: Boolean): (HoodieKey, Option[HoodieRecordLocation]) = {
    //use keygen for sqlMergeIntoPrepped recordKey and partitionPath because the keygenerator handles
    //fetching from the meta fields if they are populated and otherwise doing keygen
    val recordKey = if (useMetaFieldsForRecordKeyAndPartition) {
      sourceRow.getString(HoodieRecord.RECORD_KEY_META_FIELD_ORD)
    } else {
      sparkKeyGenerator.get.getRecordKey(sourceRow, schema).toString
    }

    val partitionPath = if (useMetaFieldsForRecordKeyAndPartition) {
      sourceRow.getString(HoodieRecord.PARTITION_PATH_META_FIELD_ORD)
    } else {
      sparkKeyGenerator.get.getPartitionPath(sourceRow, schema).toString
    }

    val instantTime: Option[String] = if (fetchRecordLocationFromMetaFields) {
      Option(sourceRow.getString(HoodieRecord.COMMIT_TIME_METADATA_FIELD_ORD))
    } else {
      None
    }

    val fileName: Option[String] = if (fetchRecordLocationFromMetaFields) {
      Option(sourceRow.getString(HoodieRecord.FILENAME_META_FIELD_ORD))
    } else {
      None
    }

    val recordLocation: Option[HoodieRecordLocation] = if (instantTime.isDefined && fileName.isDefined) {
      val fileId = FSUtils.getFileId(fileName.get)
      Some(new HoodieRecordLocation(instantTime.get, fileId))
    } else {
      None
    }

    (new HoodieKey(recordKey, partitionPath), recordLocation)
  }

  /**
   * Gets the ordering value from the ordering fields of an Avro record.
   * When `requiresOrderingValue` is false (e.g., COMMIT_TIME_ORDERING or OverwriteWithLatestAvroPayload),
   * null values are allowed and a default ordering value is used.
   * Otherwise, throws IllegalArgumentException if any ordering field has a null value.
   */
  /**
   * Returns the function that reads the ordering value off a record, chosen once for the write
   * rather than per record: when an ordering value is required a missing one is an error, and when
   * it is not (COMMIT_TIME_ORDERING or OverwriteWithLatestAvroPayload) it is replaced by the
   * default ordering value.
   */
  private def orderingValueExtractor(orderingFields: java.util.List[String],
                                     consistentLogicalTimestampEnabled: Boolean,
                                     requiresOrderingValue: Boolean): (GenericRecord, String) => Comparable[_] = {
    if (requiresOrderingValue) {
      (avroRec, recordKey) =>
        OrderingValues.create(
          orderingFields,
          JFunction.toJavaFunction[String, Comparable[_]](field => {
            val fieldVal = HoodieAvroUtils.getNestedFieldVal(avroRec, field, false, consistentLogicalTimestampEnabled)
            if (OrderingValues.isMissing(fieldVal.asInstanceOf[Comparable[_]])) {
              throw new IllegalArgumentException(
                s"Ordering field '$field' has null value for record key '$recordKey'. " +
                  s"Please ensure all records have non-null values for the ordering field, " +
                  s"or use a payload class that doesn't require ordering (e.g., OverwriteWithLatestAvroPayload).")
            }
            fieldVal.asInstanceOf[Comparable[_]]
          }))
    } else {
      (avroRec, _) =>
        OrderingValues.create(
          orderingFields,
          JFunction.toJavaFunction[String, Comparable[_]](field => {
            val fieldVal = HoodieAvroUtils.getNestedFieldVal(avroRec, field, false, consistentLogicalTimestampEnabled)
            if (OrderingValues.isMissing(fieldVal.asInstanceOf[Comparable[_]])) {
              OrderingValues.getDefault.asInstanceOf[Comparable[_]]
            } else {
              fieldVal.asInstanceOf[Comparable[_]]
            }
          }))
    }
  }
}
