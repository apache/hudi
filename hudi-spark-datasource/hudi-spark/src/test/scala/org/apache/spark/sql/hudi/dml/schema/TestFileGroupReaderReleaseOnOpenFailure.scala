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

package org.apache.spark.sql.hudi.dml.schema

import org.apache.hudi.HoodieSparkUtils
import org.apache.hudi.common.config.HoodieReaderConfig

import org.apache.hadoop.fs.{FSDataInputStream, FSInputStream, LocalFileSystem, Path}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.hudi.common.{ExclusiveSuite, HoodieSparkSqlTestBase}
import org.junit.jupiter.api.Tag

import java.io.IOException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong}

/**
 * A merge-on-read snapshot read that fails while the file group reader loads its log files closes every base file
 * stream it opened rather than leaving one open with nothing to close it.
 *
 * The row-based read opens the base file before it loads the log files, so the failure finds the base file open, whether
 * the scan returns rows or returns the merged rows as batches. The vectorized read loads the log files first and, when
 * it merges by position, opens the base file on another thread meanwhile, closing it once that open completes, so the
 * open and its close can follow the failed query.
 *
 * Exclusive: it replaces the local file system of the shared Hadoop conf, which every concurrently running suite reads.
 */
@Tag("functional")
class TestFileGroupReaderReleaseOnOpenFailure extends HoodieSparkSqlTestBase with ExclusiveSuite with AdaptiveSparkPlanHelper {
  private val functional = new org.scalatest.Tag("functional")

  test("A failed log file read releases the opened base file", functional) {
    withLogFileTable { (tableName, _) =>
      withSQLConf(HoodieReaderConfig.VECTORIZED_MOR_READ_ENABLED.key -> "false") {
        // Control: a read that completes leaves no base file stream open, so the count observes every close.
        OpenTrackingLocalFileSystem.reset(failLogs = false)
        assert(spark.sql(s"select name from $tableName").collect().map(_.getString(0)).toSeq == Seq("a2"))
        assert(OpenTrackingLocalFileSystem.baseFileOpens.get() > 0, "the control read must open the base file")
        assert(OpenTrackingLocalFileSystem.openBaseFiles.get() == 0,
          s"base file streams left open after a completed read: ${OpenTrackingLocalFileSystem.openBaseFiles.get()}")

        val read = spark.sql(s"select id, name from $tableName")
        assert(!scanReturnsBatches(read), "the scan must return rows")
        OpenTrackingLocalFileSystem.reset(failLogs = true)
        assertFailsOnInjectedLogFailure(read)
        assert(OpenTrackingLocalFileSystem.baseFileOpens.get() > 0, "the read must open the base file before the log files")
        assert(OpenTrackingLocalFileSystem.openBaseFiles.get() == 0,
          s"base file streams left open after the failed read: ${OpenTrackingLocalFileSystem.openBaseFiles.get()}")
      }
    }
  }

  test("A failed log file read of a batch scan merged row by row releases the opened base file", functional) {
    withLogFileTable { (_, basePath) =>
      // The session leaves the vectorized merge on, so the scan returns batches. The read option turns the merge off,
      // so the file group reader merges row by row and returns the rows as batches.
      withSQLConf(HoodieReaderConfig.VECTORIZED_MOR_READ_ENABLED.key -> "true") {
        val read = spark.read.format("hudi").option(HoodieReaderConfig.VECTORIZED_MOR_READ_ENABLED.key, "false")
          .load(basePath).select("id", "name")
        assert(scanReturnsBatches(read), "the scan must return batches")
        OpenTrackingLocalFileSystem.reset(failLogs = true)
        assertFailsOnInjectedLogFailure(read)
        assert(OpenTrackingLocalFileSystem.earlyBaseOpens.get() == 0, "the read must merge row by row")
        assert(OpenTrackingLocalFileSystem.baseFileOpens.get() > 0, "the read must open the base file before the log files")
        assert(OpenTrackingLocalFileSystem.openBaseFiles.get() == 0,
          s"base file streams left open after the failed read: ${OpenTrackingLocalFileSystem.openBaseFiles.get()}")
      }
    }
  }

  test("A failed log file read of a vectorized merge-on-read scan closes any base file it opened", functional) {
    // The base file is opened ahead of the log scan only when the log records are merged by position
    assume(HoodieSparkUtils.gteqSpark3_5, "position-based merging requires Spark 3.5+")
    withLogFileTable { (tableName, _) =>
      withSQLConf(HoodieReaderConfig.VECTORIZED_MOR_READ_ENABLED.key -> "true",
        HoodieReaderConfig.MERGE_USE_RECORD_POSITIONS.key -> "true") {
        val read = spark.sql(s"select id, name from $tableName")
        assert(scanReturnsBatches(read), "the scan must return batches")
        // An open ahead of the log scan that is still running when the log file fails: it completes after the failure
        OpenTrackingLocalFileSystem.reset(failLogs = true, earlyOpenDelayMs = 2000)
        assertFailsOnInjectedLogFailure(read)
        // A base file opened ahead of the log scan is closed once its open completes, which here follows the failure.
        // The open runs on a pool thread that may not have started when the query fails, so wait for it to happen.
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
        while ((OpenTrackingLocalFileSystem.earlyBaseOpens.get() == 0
          || OpenTrackingLocalFileSystem.baseOpensInFlight.get() != 0
          || OpenTrackingLocalFileSystem.openBaseFiles.get() != 0)
          && System.nanoTime() < deadline) {
          Thread.sleep(50)
        }
        assert(OpenTrackingLocalFileSystem.earlyBaseOpens.get() > 0,
          "the vectorized read must open the base file ahead of the log scan")
        assert(OpenTrackingLocalFileSystem.baseOpensInFlight.get() == 0, "the open ahead of the log scan must complete")
        assert(OpenTrackingLocalFileSystem.openBaseFiles.get() == 0,
          s"base file streams left open after the failed read: ${OpenTrackingLocalFileSystem.openBaseFiles.get()}")
      }
    }
  }

  /**
   * Runs `f` on the name and base path of a merge-on-read table whose file slice has a log file, read through
   * [[OpenTrackingLocalFileSystem]].
   */
  private def withLogFileTable(f: (String, String) => Unit): Unit = {
    withTempDir { tmp =>
      val tableName = generateTableName
      spark.sql(
        s"""
           |create table $tableName (id int, name string, ts long) using hudi
           |tblproperties (type = 'mor', primaryKey = 'id', orderingFields = 'ts')
           |location '${tmp.getCanonicalPath}'
           |""".stripMargin)
      spark.sql(s"insert into $tableName values (1, 'a1', 1000)")
      spark.sql(s"update $tableName set name = 'a2', ts = 1001 where id = 1")
      assert(new java.io.File(tmp.getCanonicalPath).listFiles().exists(_.getName.contains(".log.")),
        "the update must leave a log file in the file slice")

      val hadoopConf = spark.sparkContext.hadoopConfiguration
      val previousImpl = hadoopConf.get("fs.file.impl")
      val previousCache = hadoopConf.get("fs.file.impl.disable.cache")
      hadoopConf.set("fs.file.impl", classOf[OpenTrackingLocalFileSystem].getName)
      hadoopConf.setBoolean("fs.file.impl.disable.cache", true)
      try {
        f(tableName, tmp.getCanonicalPath)
      } finally {
        OpenTrackingLocalFileSystem.reset(failLogs = false)
        if (previousImpl == null) hadoopConf.unset("fs.file.impl") else hadoopConf.set("fs.file.impl", previousImpl)
        if (previousCache == null) hadoopConf.unset("fs.file.impl.disable.cache") else hadoopConf.set("fs.file.impl.disable.cache", previousCache)
      }
    }
  }

  private def scanReturnsBatches(read: DataFrame): Boolean =
    collectFirst(read.queryExecution.executedPlan) { case scan: FileSourceScanExec => scan.supportsColumnar }
      .getOrElse(fail(s"no file scan in the plan: ${read.queryExecution.executedPlan}"))

  private def assertFailsOnInjectedLogFailure(read: DataFrame): Unit = {
    val failure = intercept[Exception](read.collect())
    assert(Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null)
      .exists(cause => cause.getMessage != null && cause.getMessage.contains(OpenTrackingLocalFileSystem.InjectedMessage)),
      s"the read must fail on the injected log file failure: $failure")
  }
}

/**
 * A local file system that counts open data-table base file streams, can fail to open data-table log files and can
 * slow the base file opens the file group reader starts ahead of its log scan.
 * Closes are counted on the innermost stream: Parquet unwraps nested FSDataInputStreams and closes the inner one.
 */
class OpenTrackingLocalFileSystem extends LocalFileSystem {
  override def open(path: Path, bufferSize: Int): FSDataInputStream = {
    val name = path.getName
    val dataTableFile = !path.toUri.getPath.contains("/.hoodie/")
    if (dataTableFile && name.contains(".log.") && OpenTrackingLocalFileSystem.failLogOpens.get()) {
      throw new IOException(OpenTrackingLocalFileSystem.InjectedMessage)
    }
    if (dataTableFile && name.endsWith(".parquet") && !name.contains(".log.")) {
      OpenTrackingLocalFileSystem.baseOpensInFlight.incrementAndGet()
      try {
        val early = Thread.currentThread().getName.startsWith(OpenTrackingLocalFileSystem.EarlyOpenThreadPrefix)
        val delayMs = OpenTrackingLocalFileSystem.earlyOpenDelayMs.get()
        if (early && delayMs > 0) {
          Thread.sleep(delayMs)
        }
        val stream = super.open(path, bufferSize)
        if (early) {
          OpenTrackingLocalFileSystem.earlyBaseOpens.incrementAndGet()
        }
        OpenTrackingLocalFileSystem.baseFileOpens.incrementAndGet()
        OpenTrackingLocalFileSystem.openBaseFiles.incrementAndGet()
        new FSDataInputStream(new CloseCountingInputStream(stream.getWrappedStream.asInstanceOf[FSInputStream],
          () => OpenTrackingLocalFileSystem.openBaseFiles.decrementAndGet()))
      } finally {
        OpenTrackingLocalFileSystem.baseOpensInFlight.decrementAndGet()
      }
    } else {
      super.open(path, bufferSize)
    }
  }
}

/** Delegates to `in` and runs `onClose` once, on its first close. */
class CloseCountingInputStream(in: FSInputStream, onClose: () => Unit) extends FSInputStream {
  private val closed = new AtomicBoolean(false)

  override def seek(pos: Long): Unit = in.seek(pos)

  override def getPos: Long = in.getPos

  override def seekToNewSource(targetPos: Long): Boolean = in.seekToNewSource(targetPos)

  override def read(): Int = in.read()

  override def read(b: Array[Byte], off: Int, len: Int): Int = in.read(b, off, len)

  override def read(position: Long, buffer: Array[Byte], offset: Int, length: Int): Int = in.read(position, buffer, offset, length)

  override def readFully(position: Long, buffer: Array[Byte], offset: Int, length: Int): Unit =
    in.readFully(position, buffer, offset, length)

  override def available(): Int = in.available()

  override def close(): Unit = {
    try {
      in.close()
    } finally {
      if (closed.compareAndSet(false, true)) {
        onClose()
      }
    }
  }
}

object OpenTrackingLocalFileSystem {
  val InjectedMessage = "injected log file open failure"
  /** The name prefix of the threads on which the file group reader opens a base file ahead of the log scan. */
  val EarlyOpenThreadPrefix = "hudi-base-batch-open-"
  val failLogOpens = new AtomicBoolean(false)
  val earlyOpenDelayMs = new AtomicLong()
  val baseFileOpens = new AtomicInteger()
  /** Base file opens on the threads that open a base file ahead of the log scan. */
  val earlyBaseOpens = new AtomicInteger()
  val openBaseFiles = new AtomicInteger()
  val baseOpensInFlight = new AtomicInteger()

  def reset(failLogs: Boolean, earlyOpenDelayMs: Long = 0): Unit = {
    baseFileOpens.set(0)
    earlyBaseOpens.set(0)
    openBaseFiles.set(0)
    failLogOpens.set(failLogs)
    this.earlyOpenDelayMs.set(earlyOpenDelayMs)
  }
}
