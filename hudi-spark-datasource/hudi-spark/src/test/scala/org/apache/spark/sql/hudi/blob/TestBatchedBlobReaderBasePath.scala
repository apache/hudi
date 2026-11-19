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
import org.apache.hudi.common.table.{HoodieTableConfig, HoodieTableMetaClient}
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
import java.util.Properties

/**
 * The resolution rule for blob reference paths and the DataFrame API entry point that
 * takes an explicit table base path.
 */
@Tag("functional")
class TestBatchedBlobReaderBasePath extends HoodieClientTestBase {

  private val rel = ".hoodie/.blob/pdf/f.pdf"

  /** References with a URI scheme are opened as given under every layout version, managed or not, with or without a base. */
  @Test
  def testSchemeReferencesAreOpenedAsGivenUnderEveryLayout(): Unit = {
    for (version <- Seq(None, Some("unknown"), Some("1"), Some("mixed"), Some("2")); managed <- Seq(false, true);
         base <- Seq(None, Some("/tmp/t")); path <- Seq("s3a://bucket/key.pdf", "file:/abs/key.pdf")) {
      assertEquals(path, BatchedBlobReader.resolveReferencePath(path, managed, base, version), s"$version $managed $base")
    }
  }

  /** A Hudi table without a blob layout version opens scheme-less references as written, as before layout versions existed. */
  @Test
  def testTableWithoutLayoutVersionOpensSchemeLessReferencesAsWritten(): Unit = {
    assertOpensSchemeLessReferencesAsWritten(None)
    // the overload without a layout version is the same rule
    for (managed <- Seq(false, true); path <- Seq(rel, "/abs/key.pdf", "../t2/key.pdf")) {
      assertEquals(path, BatchedBlobReader.resolveReferencePath(path, managed, Some("/tmp/t")))
    }
  }

  /** A column whose table is unknown here opens scheme-less references as written, as before layout versions existed. */
  @Test
  def testUnknownTableOpensSchemeLessReferencesAsWritten(): Unit = {
    assertOpensSchemeLessReferencesAsWritten(Some("unknown"))
  }

  private def assertOpensSchemeLessReferencesAsWritten(version: Option[String]): Unit = {
    for (managed <- Seq(false, true); base <- Seq(None, Some("/tmp/t"), Some("s3a://bucket/tables/t"));
         path <- Seq(rel, "/abs/key.pdf", ".hoodie/../../other/key.pdf")) {
      assertEquals(path, BatchedBlobReader.resolveReferencePath(path, managed, base, version), s"$version $managed $base $path")
    }
  }

  @Test
  def testVersionOneResolvesSchemeLessPathsRegardlessOfOwnership(): Unit = {
    for (managed <- Seq(false, true); path <- Seq("rel/key.pdf", "/rel/key.pdf")) {
      assertEquals(new StoragePath("/tmp/t/rel/key.pdf"),
        new StoragePath(BatchedBlobReader.resolveReferencePath(path, managed, Some("/tmp/t"), Some("1"))))
      assertEquals(new StoragePath("/tmp/t/rel/key.pdf"),
        new StoragePath(BatchedBlobReader.resolveReferencePath(path, managed, Some("/tmp/t/"), Some("1"))))
      assertEquals(new StoragePath("s3a://bucket/tables/t/rel/key.pdf"),
        new StoragePath(BatchedBlobReader.resolveReferencePath(path, managed, Some("s3a://bucket/tables/t"), Some("1"))))
    }
  }

  @Test
  def testVersionOneRequiresTheTableBaseAndRejectsEscapingPaths(): Unit = {
    for (managed <- Seq(false, true)) {
      for (path <- Seq("rel/key.pdf", "/rel/key.pdf")) {
        val error = assertThrows(classOf[IllegalArgumentException],
          () => BatchedBlobReader.resolveReferencePath(path, managed, None, Some("1")))
        assertTrue(error.getMessage.contains("is relative to its table's base path, which is unknown here"), error.getMessage)
      }
      // a sibling directory sharing the base path as a string prefix is outside the table too
      for (path <- Seq("../t2/key.pdf", ".hoodie/../../other/key.pdf")) {
        val error = assertThrows(classOf[IllegalArgumentException],
          () => BatchedBlobReader.resolveReferencePath(path, managed, Some("/tmp/t"), Some("1")))
        assertTrue(error.getMessage.contains("outside the table base path"), error.getMessage)
      }
    }
  }

  @Test
  def testMixedOrUnsupportedLayoutsRejectSchemeLessPaths(): Unit = {
    for (version <- Seq("2", "mixed"); managed <- Seq(false, true); path <- Seq("rel/key.pdf", "/abs/key.pdf")) {
      val error = assertThrows(classOf[IllegalArgumentException],
        () => BatchedBlobReader.resolveReferencePath(path, managed, Some("/tmp/t"), Some(version)))
      assertTrue(error.getMessage.contains("Unsupported or ambiguous blob layout version"), error.getMessage)
    }
  }

  /** The constructor, readBatched and processRDD signatures from before table arguments existed still read. */
  @Test
  def testSignaturesWithoutTableArgumentsStillRead(): Unit = {
    val external = new File(tempDir.toFile, "signatures.bin")
    val bytes = Array[Byte](1, 2, 3)
    Files.write(external.toPath, bytes)
    val schema = StructType(Seq(
      StructField("fid", StringType, nullable = false),
      StructField("blob", BlobType().asInstanceOf[StructType], nullable = true, blobMetadata)))
    val blob = Row(HoodieSchema.Blob.OUT_OF_LINE, null, Row(external.getAbsolutePath, null, null, false))
    val df = sparkSession.createDataFrame(sparkSession.sparkContext.parallelize(Seq(Row("a", blob)), 1), schema)
    val conf = new HadoopStorageConfiguration(sparkSession.sparkContext.hadoopConfiguration)

    assertNotNull(new BatchedBlobReader((path: StoragePath) => HoodieStorageUtils.getStorage(path, conf), 4096, 50))
    assertArrayEquals(bytes,
      BatchedBlobReader.readBatched(df, conf, 4096, 50, Some("blob"), false).collect().head.getAs[Array[Byte]]("blob"))
    val broadcastConf = sparkSession.sparkContext.broadcast[StorageConfiguration[_]](conf)
    val dataOrdinal = schema.length
    val read = BatchedBlobReader.processRDD(df.queryExecution.toRdd, schema, broadcastConf, 4096, 50, "blob")
      .map(_.getBinary(dataOrdinal)).collect()
    assertEquals(1, read.length)
    assertArrayEquals(bytes, read.head)
  }

  /** Two relative objects in one lookahead batch keep their own bytes: ranges group on the resolved path. */
  @Test
  def testReadBatchedResolvesVersionedManagedPathsAgainstExplicitTableBasePath(): Unit = {
    assertReadBatchedResolvesAgainstTableBase(Some("1"), managed = true)
  }

  @Test
  def testReadBatchedResolvesVersionedUnmanagedPaths(): Unit = {
    assertReadBatchedResolvesAgainstTableBase(Some("1"), managed = false)
  }

  private def assertReadBatchedResolvesAgainstTableBase(layoutVersion: Option[String], managed: Boolean): Unit = {
    val base = new File(tempDir.toFile, "explicit_base")
    val first = Array.tabulate[Byte](500)(i => (i % 7).toByte)
    val second = Array.tabulate[Byte](500)(i => (i % 11 + 100).toByte)
    Seq("a.pdf" -> first, "b.pdf" -> second).foreach { case (name, bytes) =>
      val f = new File(base, s".hoodie/.blob/pdf/$name")
      f.getParentFile.mkdirs()
      Files.write(f.toPath, bytes)
    }
    val schema = StructType(Seq(
      StructField("fid", StringType, nullable = false),
      StructField("blob", BlobType().asInstanceOf[StructType], nullable = true, blobMetadata)))
    def ref(name: String): Row =
      Row(HoodieSchema.Blob.OUT_OF_LINE, null, Row(s".hoodie/.blob/pdf/$name", 0L, 500L, managed))
    val df = sparkSession.createDataFrame(
      sparkSession.sparkContext.parallelize(Seq(Row("a", ref("a.pdf")), Row("b", ref("b.pdf"))), 1), schema)

    val result = BatchedBlobReader.readBatched(df,
      new HadoopStorageConfiguration(sparkSession.sparkContext.hadoopConfiguration),
      columnName = Some("blob"), tableBasePath = Some(base.getAbsolutePath), tableLayoutVersion = layoutVersion)
      .collect().map(r => r.getString(0) -> r.getAs[Array[Byte]]("blob")).toMap

    assertEquals(Set("a", "b"), result.keySet)
    assertArrayEquals(first, result("a"))
    assertArrayEquals(second, result("b"))
  }

  @Test
  def testSqlRetainsLegacyAbsolutePaths(): Unit = {
    assertSqlPathResolution(versioned = false)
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
  def testSqlResolvesPathsUsingTheProducingTableVersion(): Unit = {
    assertSqlPathResolution(versioned = true)
  }

  /** A cached DataFrame hides its table, so its scheme-less reference opens as written, even for a layout version 1 table. */
  @Test
  def testCachedVersionedSourceOpensSchemeLessReferencesAsWritten(): Unit = {
    withSqlReference(versioned = true, explicitUri = false) { source =>
      assertArrayEquals(Array[Byte](11, 23, 47),
        source.selectExpr("read_blob(blob) AS data").collect().head.getAs[Array[Byte]]("data"))
      val cached = source.cache()
      try {
        assertArrayEquals(Array[Byte](99),
          cached.selectExpr("read_blob(blob) AS data").collect().head.getAs[Array[Byte]]("data"))
      } finally {
        cached.unpersist(blocking = true)
      }
    }
  }

  @Test
  def testKnownLegacyTableKeepsAbsoluteReference(): Unit = {
    withSqlReference(versioned = false, explicitUri = false) { source =>
      assertArrayEquals(Array[Byte](99),
        source.selectExpr("read_blob(blob) AS data").collect().head.getAs[Array[Byte]]("data"))
    }
  }

  @Test
  def testCachedSourceKeepsExplicitUriReference(): Unit = {
    withSqlReference(versioned = true, explicitUri = true) { source =>
      val cached = source.cache()
      try {
        assertArrayEquals(Array[Byte](99),
          cached.selectExpr("read_blob(blob) AS data").collect().head.getAs[Array[Byte]]("data"))
      } finally {
        cached.unpersist(blocking = true)
      }
    }
  }

  private def readBatchedBytes(source: DataFrame): Array[Byte] =
    BatchedBlobReader.readBatched(source.select("fid", "blob"),
      new HadoopStorageConfiguration(sparkSession.sparkContext.hadoopConfiguration), columnName = Some("blob"))
      .collect().head.getAs[Array[Byte]]("blob")

  @Test
  def testReadBatchedDerivesTheProducingTableLayout(): Unit = {
    withSqlReference(versioned = true, explicitUri = false) { source =>
      assertArrayEquals(Array[Byte](11, 23, 47), readBatchedBytes(source),
        "readBatched with no table arguments must resolve against the layout of the table the DataFrame reads")
    }
  }

  @Test
  def testReadBatchedKnownLegacyTableKeepsAbsoluteReference(): Unit = {
    withSqlReference(versioned = false, explicitUri = false) { source =>
      assertArrayEquals(Array[Byte](99), readBatchedBytes(source))
    }
  }

  @Test
  def testReadBatchedCachedSourceKeepsExplicitUriReference(): Unit = {
    withSqlReference(versioned = true, explicitUri = true) { source =>
      val cached = source.cache()
      try {
        assertArrayEquals(Array[Byte](99), readBatchedBytes(cached))
      } finally {
        cached.unpersist(blocking = true)
      }
    }
  }

  @Test
  def testReadBatchedCachedVersionedSourceOpensSchemeLessReferencesAsWritten(): Unit = {
    withSqlReference(versioned = true, explicitUri = false) { source =>
      val cached = source.cache()
      try {
        assertArrayEquals(Array[Byte](99), readBatchedBytes(cached))
      } finally {
        cached.unpersist(blocking = true)
      }
    }
  }

  /** Streams one blob row whose reference is `reference` from a Parquet file source through readBatched with no table arguments. */
  private def readBatchedFromStream(reference: String, queryName: String): Array[Byte] = {
    val schema = StructType(Seq(
      StructField("fid", StringType, nullable = false),
      StructField("blob", BlobType().asInstanceOf[StructType], nullable = true, blobMetadata)))
    val sourceDir = new File(tempDir.toFile, s"${queryName}_source").getAbsolutePath
    val blob = Row(HoodieSchema.Blob.OUT_OF_LINE, null, Row(reference, null, null, false))
    sparkSession.createDataFrame(sparkSession.sparkContext.parallelize(Seq(Row("a", blob)), 1), schema).write.parquet(sourceDir)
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

  @Test
  def testReadBatchedOnStreamingDataFrameReadsExplicitUris(): Unit = {
    val external = new File(tempDir.toFile, "stream_external.bin")
    Files.write(external.toPath, Array[Byte](5, 6, 7))
    assertArrayEquals(Array[Byte](5, 6, 7), readBatchedFromStream(external.toURI.toString, "blob_stream_uri"))
  }

  @Test
  def testReadBatchedOnStreamingDataFrameOpensSchemeLessReferencesAsWritten(): Unit = {
    val external = new File(tempDir.toFile, "stream_schemeless.bin")
    Files.write(external.toPath, Array[Byte](5, 6, 7))
    assertArrayEquals(Array[Byte](5, 6, 7), readBatchedFromStream(external.getAbsolutePath, "blob_stream_schemeless"))
  }

  private def withSqlReference(versioned: Boolean, explicitUri: Boolean)(check: DataFrame => Unit): Unit = {
    val table = new File(tempDir.toFile, "cache_table")
    val external = new File(tempDir.toFile, "cache_external.bin")
    Files.write(external.toPath, Array[Byte](99))
    val reference = if (explicitUri) external.toURI.toString else external.getAbsolutePath
    val schema = StructType(Seq(
      StructField("fid", StringType, nullable = false),
      StructField("blob", BlobType().asInstanceOf[StructType], nullable = true, blobMetadata)))
    val blob = Row(HoodieSchema.Blob.OUT_OF_LINE, null, Row(reference, null, null, true))
    val data = sparkSession.createDataFrame(sparkSession.sparkContext.parallelize(Seq(Row("a", blob)), 1), schema)
    data.write.format("hudi").option("hoodie.table.name", "cache_table")
      .option("hoodie.datasource.write.recordkey.field", "fid")
      .option("hoodie.datasource.write.operation", "bulk_insert")
      .mode("overwrite").save(table.getAbsolutePath)
    if (versioned) {
      val stored = new File(table, external.getAbsolutePath.stripPrefix("/"))
      stored.getParentFile.mkdirs()
      Files.write(stored.toPath, Array[Byte](11, 23, 47))
      val conf = new HadoopStorageConfiguration(sparkSession.sparkContext.hadoopConfiguration)
      val meta = HoodieTableMetaClient.builder().setConf(conf).setBasePath(table.getAbsolutePath).build()
      val properties = new Properties()
      properties.setProperty("hoodie.table.blob.layout.version", "1")
      HoodieTableConfig.update(meta.getStorage, meta.getMetaPath, properties)
    }
    check(sparkSession.read.format("hudi").load(table.getAbsolutePath))
  }

  private def assertSqlPathResolution(versioned: Boolean): Unit = {
    val conf = new HadoopStorageConfiguration(sparkSession.sparkContext.hadoopConfiguration)
    val table = new File(tempDir.toFile, s"layout_$versioned")
    val external = new File(tempDir.toFile, s"external_$versioned.bin")
    val payload = Array[Byte](11, 23, 47)
    Files.write(external.toPath, if (versioned) Array[Byte](99) else payload)
    val reference = external.getAbsolutePath
    val blob = Row(HoodieSchema.Blob.OUT_OF_LINE, null, Row(reference, null, null, false))
    val schema = StructType(Seq(
      StructField("fid", StringType, nullable = false),
      StructField("blob", BlobType().asInstanceOf[StructType], nullable = true, blobMetadata)))
    val df = sparkSession.createDataFrame(sparkSession.sparkContext.parallelize(Seq(Row("a", blob)), 1), schema)
    df.write.format("hudi")
      .option("hoodie.table.name", s"layout_$versioned")
      .option("hoodie.datasource.write.recordkey.field", "fid")
      .option("hoodie.datasource.write.operation", "bulk_insert")
      .mode("overwrite").save(table.getAbsolutePath)
    if (versioned) {
      val stored = new File(table, reference.stripPrefix("/"))
      stored.getParentFile.mkdirs()
      Files.write(stored.toPath, payload)
      val meta = HoodieTableMetaClient.builder().setConf(conf).setBasePath(table.getAbsolutePath).build()
      val properties = new Properties()
      properties.setProperty("hoodie.table.blob.layout.version", "1")
      HoodieTableConfig.update(meta.getStorage, meta.getMetaPath, properties)
    }
    val query = sparkSession.read.format("hudi").load(table.getAbsolutePath)
      .selectExpr("fid", "read_blob(blob) AS data")
    val rows = query.collect()
    assertEquals(1, rows.length)
    assertArrayEquals(payload, rows.head.getAs[Array[Byte]]("data"), s"versioned=$versioned")
    if (versioned) {
      val externalBlob = Row(HoodieSchema.Blob.OUT_OF_LINE, null, Row(external.toURI.toString, null, null, false))
      val externalData = sparkSession.createDataFrame(
        sparkSession.sparkContext.parallelize(Seq(Row("a", externalBlob)), 1), schema)
      val union = sparkSession.read.format("hudi").load(table.getAbsolutePath).select("fid", "blob").unionByName(externalData)
      val resolvedBranches = union.selectExpr("fid", "read_blob(blob) AS data").collect()
      assertEquals(Seq(Seq[Byte](99), Seq[Byte](11, 23, 47)),
        resolvedBranches.map(_.getAs[Array[Byte]]("data").toSeq).sortBy(_.length).toSeq)
      val ambiguous = union.selectExpr("fid", "rand() AS nonce", "read_blob(blob) AS data")
      val error = assertThrows(classOf[Exception], () => ambiguous.collect())
      assertTrue(error.toString.contains("ambiguous blob layout version"), error.toString)
    }
  }
}
