/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.dataframe

import org.apache.hudi.{AvroConversionUtils, HoodieSchemaConversionUtils, SparkAdapterSupport}
import org.apache.hudi.common.config.TypedProperties
import org.apache.hudi.exception.HoodieKeyException
import org.apache.hudi.keygen.{KeyGenerator, KeyGenUtils, SparkKeyGeneratorInterface}
import org.apache.hudi.keygen.constant.{KeyGeneratorOptions, KeyGeneratorType}
import org.apache.hudi.keygen.factory.HoodieSparkKeyGeneratorFactory

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Expression, GenericInternalRow, Nondeterministic}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.hudi.command.SqlKeyGenerator
import org.apache.spark.sql.types.{DataType, StringType, StructField, StructType}
import org.apache.spark.unsafe.types.UTF8String

/**
 * Evaluates the table's key generator on the input row and yields
 * {@code struct<record_key: string, partition_path: string>}, so key generation is a projection
 * of the query plan and its output is the one the key generator defines.
 *
 * <p>The expression is nondeterministic because auto-generated record keys depend on the Spark
 * partition and on the position of the row within it.
 *
 * @param children  the input columns, in the order of {@code inputSchema}.
 * @param keyGenProps properties the key generator is created from.
 * @param instantTime instant of the write, the prefix of auto-generated record keys.
 * @param autoGenerateRecordKeys whether the table has no record key fields.
 * @param avroKeys whether the key generator is given the row as an Avro record, as it is on a
 *                 write of Avro records: a key generator may answer differently for the two.
 * @param avroKeysOfRefusedRows whether a row the key generator refuses a key for, as it does for
 *                              some null and empty key fields, is given to it as an Avro record,
 *                              which on a write of Avro records makes the key or raises the error.
 */
case class HoodieKeyGeneratorExpression(children: Seq[Expression],
                                        inputSchema: StructType,
                                        keyGenProps: TypedProperties,
                                        instantTime: String,
                                        autoGenerateRecordKeys: Boolean,
                                        avroKeys: Boolean,
                                        avroKeysOfRefusedRows: Boolean)
  extends Expression with Nondeterministic with CodegenFallback {

  @transient private var generateKeys: InternalRow => InternalRow = _

  override def nullable: Boolean = false

  override def dataType: DataType = HoodieKeyGeneratorExpression.OUTPUT_TYPE

  override protected def initializeInternal(partitionIndex: Int): Unit = {
    val props = TypedProperties.copy(keyGenProps)
    if (autoGenerateRecordKeys) {
      props.setProperty(KeyGenUtils.RECORD_KEY_GEN_PARTITION_ID_CONFIG, String.valueOf(partitionIndex))
      props.setProperty(KeyGenUtils.RECORD_KEY_GEN_INSTANT_TIME_CONFIG, instantTime)
    }
    val keyGenerator = HoodieSparkKeyGeneratorFactory.createKeyGenerator(props)
    generateKeys = keyGenerator match {
      case rowKeyGenerator: SparkKeyGeneratorInterface if !avroKeys =>
        val rowKeys: InternalRow => InternalRow = row => InternalRow(
          rowKeyGenerator.getRecordKey(row, inputSchema),
          rowKeyGenerator.getPartitionPath(row, inputSchema))
        if (avroKeysOfRefusedRows) {
          lazy val keysOfAvroRecord = avroKeysOf(keyGenerator)
          row => try {
            rowKeys(row)
          } catch {
            case _: HoodieKeyException => keysOfAvroRecord(row)
          }
        } else {
          rowKeys
        }
      case _ => avroKeysOf(keyGenerator)
    }
  }

  /** The keys of a row converted to an Avro record, for a key generator that reads Avro records. */
  private def avroKeysOf(keyGenerator: KeyGenerator): InternalRow => InternalRow = {
    val avroSchema = HoodieSchemaConversionUtils.convertStructTypeToHoodieSchema(
      inputSchema, HoodieKeyGeneratorExpression.AVRO_RECORD_NAME, HoodieKeyGeneratorExpression.AVRO_RECORD_NAMESPACE)
    val toAvro = AvroConversionUtils.createInternalRowToAvroConverter(inputSchema, avroSchema, nullable = false)
    row => {
      val key = keyGenerator.getKey(toAvro(row))
      InternalRow(UTF8String.fromString(key.getRecordKey), UTF8String.fromString(key.getPartitionPath))
    }
  }

  override protected def evalInternal(input: InternalRow): Any = {
    val values = new Array[Any](children.length)
    var i = 0
    while (i < values.length) {
      values(i) = children(i).eval(input)
      i += 1
    }
    generateKeys(new GenericInternalRow(values))
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression =
    copy(children = newChildren)
}

object HoodieKeyGeneratorExpression extends SparkAdapterSupport {

  private val AVRO_RECORD_NAME = "hoodie_source"
  private val AVRO_RECORD_NAMESPACE = "hoodie.source"

  val RECORD_KEY_FIELD = "record_key"
  val PARTITION_PATH_FIELD = "partition_path"

  val OUTPUT_TYPE: StructType = StructType(Seq(
    StructField(RECORD_KEY_FIELD, StringType, nullable = false),
    StructField(PARTITION_PATH_FIELD, StringType, nullable = false)))

  /**
   * The built-in key generators that read no input beyond the record key and partition path
   * fields the configuration names.
   */
  private val CONFIGURED_FIELDS_ONLY: Set[KeyGeneratorType] = {
    import KeyGeneratorType._
    Set(SIMPLE, SIMPLE_AVRO, COMPLEX, COMPLEX_AVRO, TIMESTAMP, TIMESTAMP_AVRO, CUSTOM, CUSTOM_AVRO,
      NON_PARTITION, NON_PARTITION_AVRO, GLOBAL_DELETE, GLOBAL_DELETE_AVRO)
  }

  /**
   * The key generator column over the columns of `input` the key generator reads: for a key
   * generator in [[CONFIGURED_FIELDS_ONLY]] that reads rows, the top-level columns of its record
   * key and partition path fields, so a plan that only needs the keys reads only those; every
   * column otherwise.
   */
  def column(input: DataFrame,
             keyGenProps: TypedProperties,
             instantTime: String,
             autoGenerateRecordKeys: Boolean,
             avroKeys: Boolean,
             avroKeysOfRefusedRows: Boolean): Column = {
    val fields = (if (avroKeys) None else configuredInputs(input.schema, keyGenProps))
      .getOrElse(input.schema.fields.toSeq)
    val children = fields.map(field =>
      sparkAdapter.getExpressionFromColumn(input.col("`" + field.name.replace("`", "``") + "`")))
    sparkAdapter.createColumnFromExpression(
      HoodieKeyGeneratorExpression(children, StructType(fields), keyGenProps, instantTime, autoGenerateRecordKeys, avroKeys,
        avroKeysOfRefusedRows))
  }

  /** The type of the key generator `props` configure, or of the one a SqlKeyGenerator wraps. */
  def keyGeneratorType(props: TypedProperties): KeyGeneratorType = {
    if (configuresSqlKeyGenerator(props)) {
      // A SqlKeyGenerator that wraps no key generator computes the keys with ComplexKeyGenerator.
      Option(props.getString(SqlKeyGenerator.ORIGINAL_KEYGEN_CLASS_NAME, null))
        .map(KeyGeneratorType.fromClassName).getOrElse(KeyGeneratorType.COMPLEX)
    } else {
      KeyGeneratorType.fromClassName(HoodieSparkKeyGeneratorFactory.getKeyGeneratorClassName(props))
    }
  }

  /** The record key and partition path fields `props` name, the latter without a CustomKeyGenerator partition type. */
  def keyFields(props: TypedProperties): Seq[String] =
    (props.getString(KeyGeneratorOptions.RECORDKEY_FIELD_NAME.key, "").split(",") ++
      props.getString(KeyGeneratorOptions.PARTITIONPATH_FIELD_NAME.key, "").split(",").map(_.split(":")(0)))
      .map(_.trim).filter(_.nonEmpty).toSeq

  private def configuresSqlKeyGenerator(props: TypedProperties): Boolean =
    HoodieSparkKeyGeneratorFactory.getKeyGeneratorClassName(props) == classOf[SqlKeyGenerator].getName

  /**
   * The fields of `schema` a key generator in [[CONFIGURED_FIELDS_ONLY]] reads, in the order of
   * `schema`: the top-level column of each key field, and for a SqlKeyGenerator also the columns
   * of its partition schema, which it reads timestamps from. None when the key generator is not
   * one of those or a key field is not under a column of `schema`.
   */
  private def configuredInputs(schema: StructType, props: TypedProperties): Option[Seq[StructField]] = {
    if (!CONFIGURED_FIELDS_ONLY.contains(keyGeneratorType(props))) {
      None
    } else {
      val keyColumns = keyFields(props).map(_.split("\\.")(0)).toSet
      val sqlPartitionColumns = if (configuresSqlKeyGenerator(props)) {
        Option(props.getString(SqlKeyGenerator.PARTITION_SCHEMA, null)).filter(_.nonEmpty)
          .map(ddl => StructType.fromDDL(ddl).fieldNames.toSet).getOrElse(Set.empty[String])
      } else {
        Set.empty[String]
      }
      if (keyColumns.forall(schema.fieldNames.contains)) {
        Some(schema.fields.toSeq.filter(field => keyColumns.contains(field.name) || sqlPartitionColumns.contains(field.name)))
      } else {
        None
      }
    }
  }
}
