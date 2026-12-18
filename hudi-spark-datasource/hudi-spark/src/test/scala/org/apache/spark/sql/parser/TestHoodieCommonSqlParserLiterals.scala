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

package org.apache.spark.sql.parser

import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.execution.SparkSqlParser
import org.apache.spark.sql.hudi.common.HoodieSparkSqlTestBase
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StringType
import org.apache.spark.unsafe.types.UTF8String

/**
 * Covers [[HoodieCommonSqlParser.withLiteralsAsWritten]]: a long statement whose literals hold no escape
 * is parsed with literals kept as written, and gives the same plan as the unescaping parse.
 */
class TestHoodieCommonSqlParserLiterals extends HoodieSparkSqlTestBase {

  private val padding = "x" * HoodieCommonSqlParser.LITERALS_AS_WRITTEN_MIN_LENGTH

  /** A backslash in a comment changes no literal but turns the fast path off: the reference parse. */
  private def unescapingParse(sql: String): LogicalPlan =
    spark.sessionState.sqlParser.parsePlan(sql + " /* \\ */")

  private def parse(sql: String): LogicalPlan = spark.sessionState.sqlParser.parsePlan(sql)

  /**
   * Same literal values, and the same plan once expression ids are left out (each parse gives an
   * alias a new one).
   */
  private def assertSamePlan(sql: String): Unit = {
    def withoutExprIds(plan: LogicalPlan) = plan.treeString(verbose = true).replaceAll("#\\d+", "#")
    val (plan, reference) = (parse(sql), unescapingParse(sql))
    assert(stringLiterals(plan) == stringLiterals(reference), sql.take(80))
    assert(withoutExprIds(plan) == withoutExprIds(reference), sql.take(80))
  }

  private def stringLiterals(plan: LogicalPlan): Seq[String] = plan.collect { case p =>
    p.expressions.flatMap(_.collect {
      case Literal(v: UTF8String, StringType) => v.toString
    })
  }.flatten

  private def usesLiteralsAsWritten(sql: String): Boolean =
    HoodieCommonSqlParser.withLiteralsAsWritten(sql)(SQLConf.get.escapedStringLiterals)

  test("Literal fast path: applies only to long statements with nothing that could change a literal") {
    assert(usesLiteralsAsWritten(s"SELECT '$padding'"))
    assert(!usesLiteralsAsWritten("SELECT 'short'"))
    assert(!usesLiteralsAsWritten(s"SELECT 'a\\tb', '$padding'"))
    assert(!usesLiteralsAsWritten(s"SELECT r'raw', '$padding'"))
    assert(!usesLiteralsAsWritten(s"""SELECT R"raw", '$padding'"""))
    assert(!usesLiteralsAsWritten(s"SELECT '$${pattern}', '$padding'"))
    assert(!usesLiteralsAsWritten(s"SELECT 'it''s', '$padding'"))
    assert(!usesLiteralsAsWritten("SELECT \"say \"\"hi\"\"\", '" + padding + "'"))
    assert(!usesLiteralsAsWritten(s"SELECT '', '$padding'"))
    // Too strict, never wrong: a literal ending in r is not a raw literal, but is treated as one.
    assert(!usesLiteralsAsWritten(s"SELECT 'peter', '$padding'"))
    // The session's own setting is untouched.
    assert(!spark.sessionState.conf.escapedStringLiterals)
    assert(!SQLConf.get.escapedStringLiterals)
  }

  test("Literal fast path: parsePlan hands Spark's parser the conf with literals kept as written") {
    var seen = Seq.empty[Boolean]
    val recording = new SparkSqlParser() {
      override def parsePlan(sqlText: String): LogicalPlan = {
        seen :+= SQLConf.get.escapedStringLiterals
        super.parsePlan(sqlText)
      }
    }
    val parser = new HoodieCommonSqlParser(spark, recording)
    parser.parsePlan(s"SELECT '$padding'")
    parser.parsePlan(s"SELECT 'a\\tb', '$padding'")
    assert(seen == Seq(true, false))
  }

  test("Literal fast path: the conf copy keeps the session's settings and leaves the session alone") {
    spark.conf.set("hoodie.test.literal.fastpath", "kept")
    try {
      val asWritten = HoodieCommonSqlParser.literalsAsWritten(SQLConf.get)
      assert(asWritten.escapedStringLiterals)
      assert(asWritten.getConfString("hoodie.test.literal.fastpath") == "kept")
      assert(asWritten.ansiEnabled == SQLConf.get.ansiEnabled)
      assert(!SQLConf.get.escapedStringLiterals)
    } finally {
      spark.conf.unset("hoodie.test.literal.fastpath")
    }
  }

  test("Literal fast path: a substituted variable is unescaped as before") {
    spark.conf.set("literal_fastpath_var", "a\\tb")
    try {
      assert(stringLiterals(parse(s"SELECT '$${literal_fastpath_var}', '$padding'")).contains("a\tb"))
    } finally {
      spark.conf.unset("literal_fastpath_var")
    }
  }

  test("Literal fast path: same plan and literal values as the unescaping parse") {
    val vector = (0 until 1024).map(i => f"${(i - 512) / 1000.0}%.6f").mkString("[", ",", "]")
    val statements = Seq(
      s"SELECT * FROM hudi_vector_search('db.t', 'embedding', from_json('$vector', 'array<double>'), 11, " +
        "'l2', 'brute_force')",
      s"""SELECT 'a' 'b', "double quoted", 'héllo ✓', DATE '2024-01-01', '$padding'""",
      s"SELECT * FROM t WHERE name LIKE '%a!_b%' ESCAPE '!' AND p = '$padding'",
      s"SELECT X'0A0B', INTERVAL '1' DAY, '$padding'",
      s"SELECT /* a comment with 'quotes' */ concat('$padding', `col``name`) AS c FROM db.t",
      s"WITH q AS (SELECT '$padding' AS s) SELECT s FROM q TIMESTAMP AS OF '2024-01-01 00:00:00'")
    statements.foreach { sql =>
      assert(usesLiteralsAsWritten(sql), sql.take(80))
      assertSamePlan(sql)
      assert(stringLiterals(parse(sql)).nonEmpty, sql.take(80))
    }
    assert(stringLiterals(parse(statements.head)).contains(vector))
  }

  test("Literal fast path: SET and double-quoted identifiers parse as before") {
    val set = s"SET hoodie.test.literal.fastpath = '$padding'"
    assert(usesLiteralsAsWritten(set))
    // SET keeps the rest of the line as its value, so the reference is Spark's own parser, not a trailing comment.
    assert(parse(set) == new SparkSqlParser().parsePlan(set))
    spark.conf.set("spark.sql.ansi.enabled", "true")
    spark.conf.set("spark.sql.ansi.doubleQuotedIdentifiers", "true")
    try {
      val sql = s"""SELECT "col", '$padding' FROM db.t"""
      assert(usesLiteralsAsWritten(sql))
      assertSamePlan(sql)
    } finally {
      spark.conf.unset("spark.sql.ansi.doubleQuotedIdentifiers")
      spark.conf.unset("spark.sql.ansi.enabled")
    }
  }

  test("Literal fast path: escapes and raw literals still parse as before") {
    val tab = parse(s"SELECT 'a\\tb', '$padding'")
    assert(stringLiterals(tab).contains("a\tb"))
    val raw = parse(s"SELECT r'a\\tb', '$padding'")
    assert(stringLiterals(raw).contains("a\\tb"))
  }

  test("Literal fast path: statements Hudi's extended grammar parses give the same plan") {
    // Both go through Hudi's extended AST builder: CREATE INDEX by name, the query because it has " vector".
    Seq(
      s"create index idx_name on db.t (name) options(comment = '$padding')",
      s"SELECT 'a' 'b', '$padding' AS vector FROM db.t").foreach { sql =>
      assert(usesLiteralsAsWritten(sql), sql.take(80))
      assertSamePlan(sql)
    }
  }
}
