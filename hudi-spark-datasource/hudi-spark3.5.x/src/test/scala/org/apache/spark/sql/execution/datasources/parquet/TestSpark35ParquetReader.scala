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

package org.apache.spark.sql.execution.datasources.parquet

import org.apache.hudi.common.util.{Option => HOption}
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem
import org.apache.hudi.hadoop.fs.RecordingLocalFileSystem.Call
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FSDataInputStream, Path, RawLocalFileSystem}
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.schema.MessageTypeParser
import org.apache.spark.paths.SparkPath
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.datasources.{FileFormat, PartitionedFile}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{StringType, StructField, StructType}
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.junit.jupiter.api.{BeforeEach, Tag}
import org.junit.jupiter.api.Assertions.{assertEquals, assertThrows}
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.{CsvSource, ValueSource}

import java.io.{File, IOException}
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.JavaConverters._

/**
 * Tests how [[Spark35ParquetReader]] uses the listed length of a file.
 */
@Tag("functional")
class TestSpark35ParquetReader {

  private var file: Path = _
  private var fileLength: Long = _

  @BeforeEach
  def writeFile(@TempDir tempDir: File): Unit = {
    file = new Path(new File(tempDir, "data.parquet").toURI)
    val schema = MessageTypeParser.parseMessageType("message data { required binary id (UTF8); }")
    val writer = ExampleParquetWriter.builder(file).withType(schema).build()
    Seq("0", "1").foreach(id => writer.write(new SimpleGroupFactory(schema).newGroup().append("id", id)))
    writer.close()
    fileLength = new File(file.toUri).length()
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testReadWithListedLength(vectorized: Boolean): Unit = {
    val hadoopConf = new Configuration()
    RecordingLocalFileSystem.register(hadoopConf)
    // The record reader always looks up the status and opens the file. The footer read adds one open at the
    // listed length, and one status lookup and open more when it fails there and falls back.
    Seq((fileLength, 1, 2), (fileLength - 7, 2, 3), (fileLength + 7, 2, 3)).foreach { case (length, statusLookups, opens) =>
      RecordingLocalFileSystem.reset()
      val description = s"length $length of $fileLength"
      assertEquals(Set("0", "1"), read(vectorized, length, hadoopConf), description)
      assertEquals(statusLookups, countCalls("getFileStatus"), s"$description: status lookups")
      assertEquals(opens, countCalls("open"), s"$description: opens")
    }
  }

  @ParameterizedTest
  @CsvSource(Array(
    "java.io.FileNotFoundException,1",
    "java.net.SocketTimeoutException,1",
    "java.nio.channels.ClosedByInterruptException,1",
    "java.io.EOFException,2"))
  def testFooterReadFallsBackOnlyOnFailuresAWrongLengthCanCause(failure: String, expectedOpens: Int): Unit = {
    val hadoopConf = new Configuration()
    hadoopConf.set("fs.file.impl", classOf[OpenFailingLocalFileSystem].getName)
    hadoopConf.setBoolean("fs.file.impl.disable.cache", true)
    hadoopConf.set(OpenFailingLocalFileSystem.FAILURE_KEY, failure)
    OpenFailingLocalFileSystem.opens.set(0)
    val thrown = assertThrows(classOf[IOException], () => read(vectorized = true, fileLength, hadoopConf))
    assertEquals(failure, thrown.getClass.getName)
    assertEquals(expectedOpens, OpenFailingLocalFileSystem.opens.get())
  }

  private def read(vectorized: Boolean, length: Long, hadoopConf: Configuration): Set[String] = {
    val reader = Spark35ParquetReader.build(
      vectorized, new SQLConf(), Map(FileFormat.OPTION_RETURNING_BATCH -> vectorized.toString), hadoopConf)
    reader.read(PartitionedFile(InternalRow.empty, SparkPath.fromPath(file), 0, fileLength), length,
        StructType(Seq(StructField("id", StringType))), new StructType(), HOption.empty(), Seq.empty,
        new HadoopStorageConfiguration(hadoopConf), HOption.empty())
      .asInstanceOf[Iterator[Any]]
      .flatMap {
        case batch: ColumnarBatch => batch.rowIterator().asScala.map(_.getUTF8String(0).toString)
        case row: InternalRow => Iterator(row.getUTF8String(0).toString)
      }.toSet
  }

  private def countCalls(operation: String): Long =
    RecordingLocalFileSystem.count(Call.operation(operation).and(Call.pathEndsWith(file.getName)))
}

/**
 * A local file system whose opens are counted and fail with the exception class set in the configuration.
 */
class OpenFailingLocalFileSystem extends RawLocalFileSystem {
  override def open(path: Path, bufferSize: Int): FSDataInputStream = {
    OpenFailingLocalFileSystem.opens.incrementAndGet()
    throw Class.forName(getConf.get(OpenFailingLocalFileSystem.FAILURE_KEY)).getDeclaredConstructor().newInstance().asInstanceOf[IOException]
  }
}

object OpenFailingLocalFileSystem {
  val FAILURE_KEY = "test.open.failure"
  val opens = new AtomicInteger()
}
