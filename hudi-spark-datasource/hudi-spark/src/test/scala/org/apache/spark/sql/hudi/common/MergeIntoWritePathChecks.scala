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

import org.apache.hudi.{DataFrameWritePath, DataFrameWriteSpec, DataSourceWriteOptions, HoodieSparkSqlWriter}
import org.apache.hudi.exception.HoodieNotSupportedException

import org.apache.spark.sql.hudi.command.payload.ExpressionPayload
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
 * enabled, where a statement is written with its clauses evaluated in the plan of the write. A test fails when one
 * of its statements stays on the RDD write path, or leaves its clauses to its payload class, for a reason it is not
 * listed with in [[MergeIntoWritePathChecks.EXPECTED_FALLBACKS_RESOURCE]], and when it is listed with a reason none
 * of its statements does so for any more, so the list is exactly what does not run that way.
 *
 * With the environment variable [[MergeIntoWritePathChecks.REPORT_FILE_ENV]] naming a file, nothing is checked
 * and what each test's statements did is appended to the file, in the format of the list. With
 * [[MergeIntoWritePathChecks.STRICT_ENV]] true, a statement fails where it would not be written that way.
 */
trait MergeIntoWritePathChecks extends HoodieSparkSqlTestBase {

  import MergeIntoWritePathChecks._

  override protected def test(testName: String, testTags: Tag*)(testFun: => Any)(implicit pos: source.Position): Unit = {
    super.test(testName, testTags: _*) {
      val outcomes = new ConcurrentHashMap[String, AtomicInteger]()
      // Why the write before on the same thread did not take the clauses of its statement, which is then written
      // again without them.
      val clausesRefused = new ConcurrentHashMap[Thread, String]()
      // The suites of a run are run one after the other, so every statement written meanwhile, on any thread, is
      // one of this test.
      val suite = getClass.getSimpleName
      def statements: Map[String, Int] = outcomes.asScala.map { case (outcome, count) => outcome -> count.get }.toMap
      try DataFrameWritePath.listeningToSelections { (spec, fallbackReason) =>
        if (isMergeInto(spec)) {
          val refused = Option(clausesRefused.remove(Thread.currentThread()))
          if (spec.mergeClauses.isDefined && fallbackReason.isDefined && !strict) {
            clausesRefused.put(Thread.currentThread(), fallbackReason.get)
          } else if (spec.mergeClauses.isDefined && fallbackReason.isDefined) {
            outcomes.computeIfAbsent(CLAUSES_IN_PAYLOAD + fallbackReason.get, _ => new AtomicInteger()).incrementAndGet()
          } else {
            val outcome = fallbackReason.getOrElse {
              if (spec.mergeClauses.isDefined) {
                CLAUSES_IN_PLAN
              } else if (evaluatesClausesInPayload(spec)) {
                CLAUSES_IN_PAYLOAD + refused.getOrElse("not offered to the write")
              } else {
                ON_DATAFRAME_WRITE_PATH
              }
            }
            outcomes.computeIfAbsent(outcome, _ => new AtomicInteger()).incrementAndGet()
          }
          // As the write would with falling back disabled, which leaves the statement to the payload class or to
          // the RDD write path otherwise.
          if (strict) {
            fallbackReason.foreach(reason => throw new HoodieNotSupportedException(
              s"${DataFrameWritePath.FALLBACK_LOG_PREFIX}$reason, and ${DataSourceWriteOptions.DATAFRAME_WRITE_PATH_FALLBACK_ENABLE.key} is false"))
          }
        }
      } {
        testFun
      } finally {
        reportFile.foreach(file => report(file, suite, testName, statements))
      }
      if (reportFile.isEmpty && !strict) {
        check(suite, testName, statements.keySet - ON_DATAFRAME_WRITE_PATH - CLAUSES_IN_PLAN)
      }
    }
  }
}

object MergeIntoWritePathChecks {

  /** The fallbacks the tests expect, a line of suite, test and reason each, separated by tabs. */
  val EXPECTED_FALLBACKS_RESOURCE = "/merge-into-write-path-fallbacks.tsv"

  val REPORT_FILE_ENV = "HUDI_MERGE_INTO_WRITE_PATH_REPORT"

  private val ON_DATAFRAME_WRITE_PATH = "on the DataFrame write path"

  private val CLAUSES_IN_PLAN = "on the DataFrame write path, clauses evaluated in the plan"

  private val CLAUSES_IN_PAYLOAD = "clauses left to the payload class: "

  /**
   * With this environment variable true, a MERGE INTO statement fails as it would with
   * DataSourceWriteOptions.DATAFRAME_WRITE_PATH_FALLBACK_ENABLE false, at the first write that does not take it on
   * the DataFrame write path with its clauses evaluated in the plan, and nothing is checked.
   */
  val STRICT_ENV = "HUDI_MERGE_INTO_WRITE_PATH_STRICT"

  private def reportFile: Option[String] = Option(System.getenv(REPORT_FILE_ENV)).filter(_.nonEmpty)

  private def strict: Boolean = Option(System.getenv(STRICT_ENV)).exists(_.toBoolean)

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

  private def evaluatesClausesInPayload(spec: DataFrameWriteSpec): Boolean =
    spec.parameters.get(DataSourceWriteOptions.PAYLOAD_CLASS_NAME.key).contains(classOf[ExpressionPayload].getCanonicalName)

  private def check(suite: String, testName: String, fallbacks: Set[String]): Unit = {
    val expected = expectedFallbacks.getOrElse((suite, testName), Set.empty)
    val unexpected = fallbacks -- expected
    val gone = expected -- fallbacks
    assert(unexpected.isEmpty, s"MERGE INTO did not run on the DataFrame write path with its clauses evaluated in the "
      + s"plan, for a reason $EXPECTED_FALLBACKS_RESOURCE does not list for this test: ${unexpected.mkString("; ")}")
    assert(gone.isEmpty, s"No MERGE INTO of this test is kept from that any more by a reason "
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
