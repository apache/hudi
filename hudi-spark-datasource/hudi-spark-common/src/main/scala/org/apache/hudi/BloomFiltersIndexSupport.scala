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

package org.apache.hudi

import org.apache.hudi.HoodieConversionUtils.toScalaOption
import org.apache.hudi.common.config.HoodieMetadataConfig
import org.apache.hudi.common.model.FileSlice
import org.apache.hudi.common.table.HoodieTableMetaClient
import org.apache.hudi.core.read.BaseHoodieTableFileIndex
import org.apache.hudi.metadata.HoodieTableMetadataUtil

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.Expression

class BloomFiltersIndexSupport(spark: SparkSession,
                               metadataConfig: HoodieMetadataConfig,
                               metaClient: HoodieTableMetaClient) extends SparkBaseIndexSupport(spark, metadataConfig, metaClient) {

  override def getIndexName: String = BloomFiltersIndexSupport.INDEX_NAME

  override def computeCandidateFileNames(fileIndex: HoodieFileIndex,
                                         queryFilters: Seq[Expression],
                                         queryReferencedColumns: Seq[String],
                                         prunedPartitionsAndFileSlices: Seq[(Option[BaseHoodieTableFileIndex.PartitionPath], Seq[FileSlice])],
                                         shouldPushDownFilesFilter: Boolean
                                        ): Option[Set[String]] = {
    val (_, recordKeys) = filterQueriesWithRecordKey(queryFilters)
    if (recordKeys.isEmpty) {
      None
    } else {
      val partitionsAndFileSlices = prunedPartitionsAndFileSlices.flatMap { case (partition, fileSlices) =>
        fileSlices.map(slice => (partition.map(_.getPath).getOrElse(""), slice))
      }
      // Logs may introduce keys absent from the base bloom, so only the base files of slices without logs are checked.
      // A missing bloom cannot rule out a match.
      val keptBaseFileNames = getCandidateFilesFromBloomFilters(HoodieTableMetadataUtil.PARTITION_NAME_BLOOM_FILTERS,
        partitionsAndFileSlices.collect { case (partitionPath, slice) if !slice.getLatestLogFile.isPresent && slice.getBaseFile.isPresent =>
          (partitionPath, slice.getBaseFile.get.getFileName)
        }, recordKeys)
      // One log filename retains the entire slice.
      val candidateFileNames = partitionsAndFileSlices.flatMap { case (_, slice) =>
        toScalaOption(slice.getLatestLogFile).map(_.getFileName)
          .orElse(toScalaOption(slice.getBaseFile).map(_.getFileName).filter(keptBaseFileNames.contains))
      }
      // Each retained slice contributes one filename. If all slices survived, the lookup lets the next index try.
      Some(candidateFileNames.toSet)
    }
  }

  override def isIndexAvailable: Boolean = {
    metadataConfig.isEnabled && metaClient.getTableConfig.getMetadataPartitions.contains(HoodieTableMetadataUtil.PARTITION_NAME_BLOOM_FILTERS)
  }

  override def invalidateCaches(): Unit = {
    // no caches for this index type, do nothing
  }

}


object BloomFiltersIndexSupport {
  val INDEX_NAME = "BLOOM_FILTERS"
}
