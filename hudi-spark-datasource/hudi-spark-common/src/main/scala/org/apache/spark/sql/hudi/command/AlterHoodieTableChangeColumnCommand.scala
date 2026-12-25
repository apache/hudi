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

package org.apache.spark.sql.hudi.command

import org.apache.hudi.HoodieSchemaConversionUtils
import org.apache.hudi.common.schema.{HoodieSchema, HoodieSchemaCompatibility, HoodieSchemaUtils}
import org.apache.hudi.common.table.{HoodieTableMetaClient, TableSchemaResolver}
import org.apache.hudi.exception.HoodieException

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.HoodieCatalogTable
import org.apache.spark.sql.hudi.HoodieSqlCommonUtils._
import org.apache.spark.sql.hudi.command.exception.HoodieAnalysisException
import org.apache.spark.sql.types.{StructField, StructType}

/**
 * Command for alter hudi table's column type.
 */
case class AlterHoodieTableChangeColumnCommand(
    tableIdentifier: TableIdentifier,
    columnName: String,
    newColumn: StructField)
  extends HoodieLeafRunnableCommand {

  override def run(sparkSession: SparkSession): Seq[Row] = {
    val resolver = sparkSession.sessionState.conf.resolver
    val hoodieCatalogTable = HoodieCatalogTable(sparkSession, tableIdentifier)

    // Find the origin column from dataSchema by column name.
    val originColumn = findColumnByName(hoodieCatalogTable.dataSchema, columnName, resolver).getOrElse(
      throw new HoodieAnalysisException(s"Can't find column `$columnName` given table data columns " +
        s"${hoodieCatalogTable.dataSchema.fieldNames.mkString("[`", "`, `", "`]")}")
    )
    // Throw an HoodieAnalysisException if the column name/dataType is changed.
    if (!columnEqual(originColumn, newColumn, resolver)) {
      throw new HoodieAnalysisException(
        "ALTER TABLE CHANGE COLUMN is not supported for changing column " +
          s"'${originColumn.name}' with type '${originColumn.dataType}' to " +
          s"'${newColumn.name}' with type '${newColumn.dataType}'")
    }

    // Get the new schema
    val newTableSchema = StructType(
      hoodieCatalogTable.tableSchema.fields.map { field =>
      if (field.name == originColumn.name) {
        newColumn
      } else {
        field
      }
    })
    val newDataSchema = StructType(
      hoodieCatalogTable.dataSchema.fields.map { field =>
        if (field.name == columnName) {
          newColumn
        } else {
          field
        }
      })
    AlterHoodieTableChangeColumnCommand.commitSchemaChange(sparkSession, hoodieCatalogTable, newTableSchema, newDataSchema)
    Seq.empty[Row]
  }
}

object AlterHoodieTableChangeColumnCommand {
  /**
   * Commits the changed schema to the table, then refreshes the schema in the catalog.
   *
   * @param sparkSession       The spark session.
   * @param hoodieCatalogTable The hoodie catalog table.
   * @param newTableSchema     The changed schema of all fields, including the partition fields.
   * @param newDataSchema      The changed schema of the data fields.
   */
  def commitSchemaChange(sparkSession: SparkSession,
                         hoodieCatalogTable: HoodieCatalogTable,
                         newTableSchema: StructType,
                         newDataSchema: StructType): Unit = {
    val tableSchema = HoodieSchemaUtils.addMetadataFields(
      new TableSchemaResolver(hoodieCatalogTable.metaClient).getTableSchema(false), false)
    // The compatibility check compares record names, and the name in the catalog can differ from the
    // one in the table schema, e.g. after a rename
    val newSchema = HoodieSchemaConversionUtils.convertUserStructTypeToHoodieSchema(
      newTableSchema, tableSchema.getName, tableSchema.getNamespace.orElse(null))

    // Validate the compatibility between new schema and origin schema.
    validateSchema(newSchema, tableSchema, hoodieCatalogTable.metaClient)
    // Commit new schema to change the table schema
    AlterHoodieTableAddColumnsCommand.commitWithSchema(newSchema, hoodieCatalogTable, sparkSession)

    // Refresh the new schema to meta
    AlterHoodieTableAddColumnsCommand.refreshSchema(sparkSession, hoodieCatalogTable, newDataSchema)
  }

  private def validateSchema(newSchema: HoodieSchema, tableSchema: HoodieSchema, metaClient: HoodieTableMetaClient): Unit = {
    if (!HoodieSchemaCompatibility.isSchemaCompatible(tableSchema, newSchema)) {
      throw new HoodieException("Failed schema compatibility check for newSchema :" + newSchema +
        ", origin table schema :" + tableSchema + ", base path :" + metaClient.getBasePath)
    }
  }
}
