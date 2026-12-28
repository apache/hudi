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

package org.apache.spark.sql.hudi.command.procedures

import org.apache.hudi.HoodieCLIUtils
import org.apache.hudi.client.SparkRDDWriteClient
import org.apache.hudi.client.bootstrap.ZeroCopyBootstrapPartitionRegistrar
import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.exception.HoodieException

import org.apache.spark.internal.Logging
import org.apache.spark.sql.Row
import org.apache.spark.sql.types.{DataTypes, Metadata, StructField, StructType}

import java.util.function.Supplier

import scala.collection.JavaConverters._

/**
 * Registers partitions of the bootstrap base path in place (zero copy bootstrap): files are listed, never read, and
 * the partitions are read-only. A table without a bootstrap base path takes `source_base_path`.
 *
 * While partitions are registered, the table is restricted: only the files partition of the metadata table, no bucket
 * index, no schema-on-read evolution, and reads with Spark only. Unregistering the last one ends this. Incremental and
 * streaming reads never return the rows of registered partitions.
 *
 * {{{
 *   call register_zero_copy_bootstrap_partitions(table => 'db.t', partitions => 'datestr=2022-01-01,datestr=2022-01-02',
 *     options => 'hoodie.metadata.index.column.stats.enable=false,hoodie.metadata.index.partition.stats.enable=false')
 * }}}
 */
class RegisterZeroCopyBootstrapPartitionsProcedure extends BaseProcedure with ProcedureBuilder with Logging {

  private val PARAMETERS = Array[ProcedureParameter](
    ProcedureParameter.optional(0, "table", DataTypes.StringType),
    ProcedureParameter.optional(1, "path", DataTypes.StringType),
    ProcedureParameter.required(2, "partitions", DataTypes.StringType),
    ProcedureParameter.optional(3, "source_base_path", DataTypes.StringType),
    ProcedureParameter.optional(4, "options", DataTypes.StringType)
  )

  private val OUTPUT_TYPE = new StructType(Array[StructField](
    StructField("instant_time", DataTypes.StringType, nullable = true, Metadata.empty),
    StructField("partitions", DataTypes.StringType, nullable = true, Metadata.empty)
  ))

  override def build: Procedure = new RegisterZeroCopyBootstrapPartitionsProcedure

  override def parameters: Array[ProcedureParameter] = PARAMETERS

  override def outputType: StructType = OUTPUT_TYPE

  override def call(args: ProcedureArgs): Seq[Row] = {
    super.checkArgs(PARAMETERS, args)

    val tableName = getArgValueOrDefault(args, PARAMETERS(0))
    val tablePath = getArgValueOrDefault(args, PARAMETERS(1))
    val partitions = getArgValueOrDefault(args, PARAMETERS(2)).get.asInstanceOf[String]
      .split(",").map(_.trim).filter(_.nonEmpty).distinct.toSeq
    if (partitions.isEmpty) {
      throw new HoodieException("No partitions given")
    }
    val confs: Map[String, String] = getArgValueOrDefault(args, PARAMETERS(4))
      .map(options => HoodieCLIUtils.extractOptions(options.asInstanceOf[String])).getOrElse(Map.empty)

    val basePath = getBasePath(tableName, tablePath)
    var client: SparkRDDWriteClient[_] = null
    try {
      client = HoodieCLIUtils.createHoodieWriteClient(sparkSession, basePath, confs, tableName.map(_.asInstanceOf[String]))
      val instantTime = ZeroCopyBootstrapPartitionRegistrar.register(client, HOption.ofNullable(getArgValueOrDefault(args, PARAMETERS(3)).map(_.asInstanceOf[String]).orNull), partitions.asJava)
      tableName.foreach(name => sparkSession.catalog.refreshTable(name.asInstanceOf[String]))
      logInfo(s"Registered partitions ${partitions.mkString(",")} of $basePath at $instantTime")
      Seq(Row(instantTime, partitions.mkString(",")))
    } finally {
      if (client != null) {
        client.close()
      }
    }
  }
}

object RegisterZeroCopyBootstrapPartitionsProcedure {
  val NAME = "register_zero_copy_bootstrap_partitions"

  def builder: Supplier[ProcedureBuilder] = new Supplier[ProcedureBuilder] {
    override def get() = new RegisterZeroCopyBootstrapPartitionsProcedure
  }
}
