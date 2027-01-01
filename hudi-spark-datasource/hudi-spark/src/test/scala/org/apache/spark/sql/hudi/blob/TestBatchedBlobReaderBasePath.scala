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

package org.apache.spark.sql.hudi.blob

import org.apache.hudi.blob.BlobTestHelpers.blobMetadata
import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.common.util.HoodieStorageUtils
import org.apache.hudi.storage.{StorageConfiguration, StoragePath}
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration
import org.apache.hudi.testutils.HoodieClientTestBase

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, Project}
import org.apache.spark.sql.types._
import org.junit.jupiter.api.{Tag, Test}
import org.junit.jupiter.api.Assertions._

import java.io.File
import java.nio.file.Files

@Tag("functional")
class TestBatchedBlobReaderBasePath extends HoodieClientTestBase {

  private val relative = ".hoodie/.blob/payload.bin"
  private val unknownBase = "which is unknown here"

  private val schema = StructType(Seq(
    StructField("fid", StringType, nullable = false),
    StructField("blob", BlobType().asInstanceOf[StructType], nullable = true, blobMetadata)))

  @Test
  def testSchemeAndAbsolutePathsAreOpenedAsGiven(): Unit = {
    for (base <- Seq(None, Some("/tmp/t"), Some("s3a://bucket/tables/t"));
         path <- Seq("s3a://bucket/key.pdf", "file:/abs/key.pdf", "/abs/key.pdf")) {
      assertEquals(path, BatchedBlobReader.resolveReferencePath(path, base), s"$base $path")
    }
  }

  @Test
  def testRelativePathsResolveAgainstTheTableBase(): Unit = {
    for (base <- Seq("/tmp/t", "/tmp/t/")) {
      assertEquals(new StoragePath("/tmp/t/rel/key.pdf"),
        new StoragePath(BatchedBlobReader.resolveReferencePath("rel/key.pdf", Some(base))))
    }
    assertEquals(new StoragePath("s3a://bucket/tables/t/rel/key.pdf"),
      new StoragePath(BatchedBlobReader.resolveReferencePath("rel/key.pdf", Some("s3a://bucket/tables/t"))))
  }

  @Test
  def testRelativePathsRequireTheTableBaseAndStayInsideIt(): Unit = {
    val unknown = assertThrows(classOf[IllegalArgumentException],
      () => BatchedBlobReader.resolveReferencePath("rel/key.pdf", None))
    assertTrue(unknown.getMessage.contains(unknownBase), unknown.getMessage)
    // t2 shares the base path as a string prefix
    for (path <- Seq("../t2/key.pdf", ".hoodie/../../other/key.pdf")) {
      val error = assertThrows(classOf[IllegalArgumentException],
        () => BatchedBlobReader.resolveReferencePath(path, Some("/tmp/t")))
      assertTrue(error.getMessage.contains("outside the table base path"), error.getMessage)
    }
  }

  @Test
  def testSignaturesWithoutTableArgumentsStillRead(): Unit = {
    val external = new File(tempDir.toFile, "signatures.bin")
    val bytes = Array[Byte](1, 2, 3)
    Files.write(external.toPath, bytes)
    val df = blobFrame(external.getAbsolutePath)
    val conf = new HadoopStorageConfiguration(sparkSession.sparkContext.hadoopConfiguration)

    assertNotNull(new BatchedBlobReader((path: StoragePath) => HoodieStorageUtils.getStorage(path, conf), 4096, 50))
    assertArrayEquals(bytes,
      BatchedBlobReader.readBatched(df, conf, 4096, 50, Some("blob"), false).collect().head.getAs[Array[Byte]]("blob"))
    val broadcastConf = sparkSession.sparkContext.broadcast[StorageConfiguration[_]](conf)
    val dataOrdinal = schema.length
    for (read <- Seq(
      BatchedBlobReader.processRDD(df.queryExecution.toRdd, schema, broadcastConf, 4096, 50, "blob"),
      BatchedBlobReader.processRDD(df.queryExecution.toRdd, schema, broadcastConf, columnName = "blob"))) {
      val data = read.map(_.getBinary(dataOrdinal)).collect()
      assertEquals(1, data.length)
      assertArrayEquals(bytes, data.head)
    }
  }

  /** Two relative objects in one lookahead batch keep their own bytes: ranges group on the resolved path. */
  @Test
  def testReadBatchedResolvesRelativePathsAgainstAnExplicitTableBase(): Unit = {
    val base = new File(tempDir.toFile, "explicit_base")
    val first = Array.tabulate[Byte](500)(i => (i % 7).toByte)
    val second = Array.tabulate[Byte](500)(i => (i % 11 + 100).toByte)
    Seq("a.pdf" -> first, "b.pdf" -> second).foreach { case (name, bytes) =>
      val f = new File(base, s".hoodie/.blob/pdf/$name")
      f.getParentFile.mkdirs()
      Files.write(f.toPath, bytes)
    }
    def ref(name: String): Row = Row(HoodieSchema.Blob.OUT_OF_LINE, null, Row(s".hoodie/.blob/pdf/$name", 0L, 500L, true))
    val df = sparkSession.createDataFrame(
      sparkSession.sparkContext.parallelize(Seq(Row("a", ref("a.pdf")), Row("b", ref("b.pdf"))), 1), schema)

    val result = BatchedBlobReader.readBatched(df,
      new HadoopStorageConfiguration(sparkSession.sparkContext.hadoopConfiguration),
      columnName = Some("blob"), tableBasePath = Some(base.getAbsolutePath))
      .collect().map(r => r.getString(0) -> r.getAs[Array[Byte]]("blob")).toMap

    assertEquals(Set("a", "b"), result.keySet)
    assertArrayEquals(first, result("a"))
    assertArrayEquals(second, result("b"))
  }

  @Test
  def testRuleRewritesUnanalyzedProjection(): Unit = {
    assertRuleRewritesProjection(analyzed = false)
  }

  @Test
  def testRuleRewritesAlreadyAnalyzedProjection(): Unit = {
    assertRuleRewritesProjection(analyzed = true)
  }

  private def assertRuleRewritesProjection(analyzed: Boolean): Unit = {
    val blob = AttributeReference("blob", BlobType().asInstanceOf[StructType])()
    val plan = Project(Seq(Alias(ReadBlobExpression(blob), "data")()), LocalRelation(blob))
    if (analyzed) {
      plan.setAnalyzed()
    }
    val rewritten = ReadBlobRule(sparkSession).apply(plan)
    assertTrue(rewritten.exists(_.isInstanceOf[BatchedBlobRead]), s"analyzed=$analyzed")
    assertFalse(rewritten.expressions.exists(_.exists(_.isInstanceOf[ReadBlobExpression])))
    assertEquals(Seq(BinaryType), rewritten.output.map(_.dataType))
  }

  @Test
  def testSqlAndReadBatchedResolveRelativePathsAgainstTheProducingTable(): Unit = {
    withHudiTable("relative_table", relative) { source =>
      assertArrayEquals(Array[Byte](11, 23, 47), readBlobSql(source))
      assertArrayEquals(Array[Byte](11, 23, 47), readBatchedBytes(source))
    }
  }

  @Test
  def testSqlAndReadBatchedOpenAbsolutePathsOnTheDefaultFileSystem(): Unit = {
    val external = new File(tempDir.toFile, "absolute_external.bin")
    Files.write(external.toPath, Array[Byte](99))
    for (reference <- Seq(external.getAbsolutePath, external.toURI.toString)) {
      withHudiTable("absolute_table", reference) { source =>
        assertArrayEquals(Array[Byte](99), readBlobSql(source), reference)
        assertArrayEquals(Array[Byte](99), readBatchedBytes(source), reference)
        val cached = source.cache()
        try {
          assertArrayEquals(Array[Byte](99), readBlobSql(cached), reference)
          assertArrayEquals(Array[Byte](99), readBatchedBytes(cached), reference)
        } finally {
          cached.unpersist(blocking = true)
        }
      }
    }
  }

  @Test
  def testCachedSourceRefusesRelativePaths(): Unit = {
    withHudiTable("cached_relative_table", relative) { source =>
      val cached = source.cache()
      try {
        assertRefusedForUnknownBase(() => readBlobSql(cached))
        assertRefusedForUnknownBase(() => readBatchedBytes(cached))
      } finally {
        cached.unpersist(blocking = true)
      }
    }
  }

  @Test
  def testUnionResolvesEachBranchAndRefusesRelativePathsWithoutOneBase(): Unit = {
    val external = new File(tempDir.toFile, "union_external.bin")
    Files.write(external.toPath, Array[Byte](99))
    withHudiTable("union_table", relative) { source =>
      val union = source.select("fid", "blob").unionByName(blobFrame(external.toURI.toString))
      assertEquals(Seq(Seq[Byte](99), Seq[Byte](11, 23, 47)),
        union.selectExpr("read_blob(blob) AS data").collect().map(_.getAs[Array[Byte]]("data").toSeq).sortBy(_.length).toSeq)
      // rand() keeps read_blob above the union, where the column has no single table
      assertRefusedForUnknownBase(() => union.selectExpr("rand() AS nonce", "read_blob(blob) AS data").collect())
    }
  }

  @Test
  def testReadBatchedOnStreamingDataFrame(): Unit = {
    val external = new File(tempDir.toFile, "stream_external.bin")
    Files.write(external.toPath, Array[Byte](5, 6, 7))
    assertArrayEquals(Array[Byte](5, 6, 7), readBatchedFromStream(external.toURI.toString, "blob_stream_uri"))
    assertArrayEquals(Array[Byte](5, 6, 7), readBatchedFromStream(external.getAbsolutePath, "blob_stream_absolute"))
    assertRefusedForUnknownBase(() => readBatchedFromStream("stream_relative.bin", "blob_stream_relative"))
  }

  private def blobFrame(reference: String): DataFrame = {
    val blob = Row(HoodieSchema.Blob.OUT_OF_LINE, null, Row(reference, null, null, false))
    sparkSession.createDataFrame(sparkSession.sparkContext.parallelize(Seq(Row("a", blob)), 1), schema)
  }

  private def readBlobSql(source: DataFrame): Array[Byte] =
    source.selectExpr("read_blob(blob) AS data").collect().head.getAs[Array[Byte]]("data")

  private def readBatchedBytes(source: DataFrame): Array[Byte] =
    BatchedBlobReader.readBatched(source.select("fid", "blob"),
      new HadoopStorageConfiguration(sparkSession.sparkContext.hadoopConfiguration), columnName = Some("blob"))
      .collect().head.getAs[Array[Byte]]("blob")

  private def assertRefusedForUnknownBase(read: () => Any): Unit = {
    val error = assertThrows(classOf[Exception], () => read())
    assertTrue(Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).exists(e =>
      e.getMessage != null && e.getMessage.contains(unknownBase)), error.toString)
  }

  /** Writes a one-row Hudi table whose blob references `reference`, storing [11, 23, 47] at the table's `relative` path. */
  private def withHudiTable(name: String, reference: String)(check: DataFrame => Unit): Unit = {
    val table = new File(tempDir.toFile, name)
    blobFrame(reference).write.format("hudi").option("hoodie.table.name", name)
      .option("hoodie.datasource.write.recordkey.field", "fid")
      .option("hoodie.datasource.write.operation", "bulk_insert")
      .mode("overwrite").save(table.getAbsolutePath)
    val stored = new File(table, relative)
    stored.getParentFile.mkdirs()
    Files.write(stored.toPath, Array[Byte](11, 23, 47))
    check(sparkSession.read.format("hudi").load(table.getAbsolutePath))
  }

  private def readBatchedFromStream(reference: String, queryName: String): Array[Byte] = {
    val sourceDir = new File(tempDir.toFile, s"${queryName}_source").getAbsolutePath
    blobFrame(reference).write.parquet(sourceDir)
    val stream = sparkSession.readStream.schema(schema).parquet(sourceDir)
    val query = BatchedBlobReader.readBatched(stream,
      new HadoopStorageConfiguration(sparkSession.sparkContext.hadoopConfiguration), columnName = Some("blob"))
      .writeStream.format("memory").queryName(queryName).outputMode("append").start()
    try {
      query.processAllAvailable()
    } finally {
      query.stop()
    }
    sparkSession.table(queryName).collect().head.getAs[Array[Byte]]("blob")
  }
}
