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

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.HoodieCatalogTable
import org.apache.spark.sql.connector.catalog.{CatalogV2Util, TableChange}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.types.StructType

/**
 * Command to set or remove the comments of several columns, or of nested fields, of a hudi table.
 */
case class AlterHoodieTableChangeColumnCommentsCommand(
    tableIdentifier: TableIdentifier,
    changes: Seq[TableChange])
  extends HoodieLeafRunnableCommand {

  override def run(sparkSession: SparkSession): Seq[Row] = {
    val resolver = sparkSession.sessionState.conf.resolver
    val hoodieCatalogTable = HoodieCatalogTable(sparkSession, tableIdentifier)

    changes.foreach {
      case change: TableChange.ColumnChange =>
        val columnName = change.fieldNames.head
        if (hoodieCatalogTable.partitionFields.exists(resolver(_, columnName))) {
          throw QueryCompilationErrors.cannotAlterPartitionColumn(
            hoodieCatalogTable.table.qualifiedName, columnName)
        }
      case _ =>
    }

    def applyChanges(schema: StructType): StructType =
      CatalogV2Util.applySchemaChanges(schema, changes, hoodieCatalogTable.table.provider, "ALTER TABLE")

    AlterHoodieTableChangeColumnCommand.commitSchemaChange(sparkSession, hoodieCatalogTable,
      applyChanges(hoodieCatalogTable.tableSchema), applyChanges(hoodieCatalogTable.dataSchema))
    Seq.empty[Row]
  }
}
