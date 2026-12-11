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

package org.apache.spark.sql.hudi.common

import org.apache.hudi.{DataFrameWritePath, DataFrameWriteSpec, HoodieSparkSqlWriter}

import org.scalactic.source
import org.scalatest.Tag

import java.io.FileWriter
import java.nio.charset.StandardCharsets
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.JavaConverters._
import scala.io.Source

/**
 * Holds every test of a suite to the write path its MERGE INTO statements take with the DataFrame write path
 * enabled. A test fails when one of its statements stays on the RDD write path for a reason it is not listed with
 * in [[MergeIntoWritePathChecks.EXPECTED_FALLBACKS_RESOURCE]], and when it is listed with a reason none of its
 * statements stays there for any more, so the list is exactly what does not run on the DataFrame write path.
 *
 * With the environment variable [[MergeIntoWritePathChecks.REPORT_FILE_ENV]] naming a file, nothing is checked
 * and what each test's statements did is appended to the file, in the format of the list.
 */
trait MergeIntoWritePathChecks extends HoodieSparkSqlTestBase {

  import MergeIntoWritePathChecks._

  override protected def test(testName: String, testTags: Tag*)(testFun: => Any)(implicit pos: source.Position): Unit = {
    super.test(testName, testTags: _*) {
      val testThread = Thread.currentThread()
      val outcomes = new ConcurrentHashMap[String, AtomicInteger]()
      // A statement is written on the thread that runs it, which tells the statements of this test from those of
      // a suite running next to it.
      DataFrameWritePath.listeningToSelections { (spec, fallbackReason) =>
        if ((Thread.currentThread() eq testThread) && isMergeInto(spec)) {
          outcomes.computeIfAbsent(fallbackReason.getOrElse(ON_DATAFRAME_WRITE_PATH), _ => new AtomicInteger()).incrementAndGet()
        }
      } {
        testFun
      }
      val suite = getClass.getSimpleName
      reportFile match {
        case Some(file) => report(file, suite, testName, outcomes.asScala.map { case (outcome, statements) => outcome -> statements.get }.toMap)
        case None => check(suite, testName, outcomes.keySet.asScala.toSet - ON_DATAFRAME_WRITE_PATH)
      }
    }
  }
}

object MergeIntoWritePathChecks {

  /** The fallbacks the tests expect, a line of suite, test and reason each, separated by tabs. */
  val EXPECTED_FALLBACKS_RESOURCE = "/merge-into-write-path-fallbacks.tsv"

  val REPORT_FILE_ENV = "HUDI_MERGE_INTO_WRITE_PATH_REPORT"

  private val ON_DATAFRAME_WRITE_PATH = "on the DataFrame write path"

  private def reportFile: Option[String] = Option(System.getenv(REPORT_FILE_ENV)).filter(_.nonEmpty)

  private lazy val expectedFallbacks: Map[(String, String), Set[String]] = {
    val source = Source.fromInputStream(getClass.getResourceAsStream(EXPECTED_FALLBACKS_RESOURCE), StandardCharsets.UTF_8.name)
    try {
      source.getLines().filterNot(line => line.trim.isEmpty || line.startsWith("#")).map(_.split("\t", 3)).toSeq
        .groupBy(fields => (fields(0), fields(1))).map { case (test, lines) => test -> lines.map(_(2)).toSet }
    } finally {
      source.close()
    }
  }

  /** Whether the write is that of a MERGE INTO statement, as an upsert or as the insert of one that matches no record. */
  private def isMergeInto(spec: DataFrameWriteSpec): Boolean =
    Seq(HoodieSparkSqlWriter.SQL_MERGE_INTO_WRITES, HoodieSparkSqlWriter.SQL_MERGE_INTO_INSERTS)
      .exists(config => spec.parameters.getOrElse(config.key, "false").toBoolean)

  private def check(suite: String, testName: String, fallbacks: Set[String]): Unit = {
    val expected = expectedFallbacks.getOrElse((suite, testName), Set.empty)
    val unexpected = fallbacks -- expected
    val gone = expected -- fallbacks
    assert(unexpected.isEmpty, s"MERGE INTO stayed on the RDD write path for a reason $EXPECTED_FALLBACKS_RESOURCE "
      + s"does not list for this test: ${unexpected.mkString("; ")}")
    assert(gone.isEmpty, s"No MERGE INTO of this test stays on the RDD write path any more for a reason "
      + s"$EXPECTED_FALLBACKS_RESOURCE lists for it, remove it there: ${gone.mkString("; ")}")
  }

  private def report(file: String, suite: String, testName: String, outcomes: Map[String, Int]): Unit = synchronized {
    val writer = new FileWriter(file, true)
    try {
      outcomes.toSeq.sorted.foreach { case (outcome, statements) =>
        writer.write(s"$suite\t$testName\t$outcome\t$statements\n")
      }
    } finally {
      writer.close()
    }
  }
}
