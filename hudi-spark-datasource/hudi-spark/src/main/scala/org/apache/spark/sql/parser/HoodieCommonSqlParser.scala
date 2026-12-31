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

import org.apache.hudi.SparkAdapterSupport
import org.apache.hudi.spark.sql.parser.{HoodieSqlCommonLexer, HoodieSqlCommonParser}

import org.antlr.v4.runtime.{CharStream, CharStreams, CodePointCharStream, CommonTokenStream, IntStream}
import org.antlr.v4.runtime.atn.PredictionMode
import org.antlr.v4.runtime.misc.{Interval, ParseCancellationException}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.{FunctionIdentifier, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.{RelationTimeTravel, UnresolvedRelation}
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.parser.{ParseErrorListener, ParseException, ParserInterface}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, TimeTravelRelation, UnresolvedWith}
import org.apache.spark.sql.catalyst.trees.Origin
import org.apache.spark.sql.internal.{ReadOnlySQLConf, SQLConf}
import org.apache.spark.sql.types.{DataType, StructType}

import scala.jdk.CollectionConverters._

class HoodieCommonSqlParser(session: SparkSession, delegate: ParserInterface)
  extends HoodieCommonSqlParserCompat with Logging with SparkAdapterSupport {

  override protected def delegateParser: ParserInterface = delegate

  private lazy val builder = new HoodieSqlCommonAstBuilder(session, delegate)
  private lazy val sparkExtendedParser = sparkAdapter.createExtendedSparkParser(session, delegate)

  override def parsePlan(sqlText: String): LogicalPlan = parse(sqlText) { parser =>
    builder.visit(parser.singleStatement()) match {
      case plan: LogicalPlan => plan
      case _ => convertNativeTimeTravel(
        HoodieCommonSqlParser.withLiteralsAsWritten(sqlText)(sparkExtendedParser.parsePlan(sqlText)))
    }
  }

  /**
   * Rewrites Spark's native time-travel node into Hudi's [[TimeTravelRelation]] so that
   * `TIMESTAMP/VERSION AS OF` on Hudi tables resolves through the Hudi resolution rule.
   * The analyzer turns it back into Spark's node when the relation is not a Hudi table.
   */
  private def convertNativeTimeTravel(plan: LogicalPlan): LogicalPlan = {
    plan.transformDownWithSubqueries {
      case RelationTimeTravel(relation: UnresolvedRelation, timestamp, version) =>
        TimeTravelRelation(relation, timestamp, version, relation)
      // The CTE definitions of a WITH clause are not children of UnresolvedWith, so the transform does
      // not reach them; rewrite them separately.
      case withClause: UnresolvedWith =>
        sparkAdapter.getCatalystPlanUtils.transformCteDefinitions(withClause, convertNativeTimeTravel)
    }
  }

  override def parseExpression(sqlText: String): Expression = delegate.parseExpression(sqlText)

  override def parseTableIdentifier(sqlText: String): TableIdentifier =
    delegate.parseTableIdentifier(sqlText)

  override def parseFunctionIdentifier(sqlText: String): FunctionIdentifier =
    delegate.parseFunctionIdentifier(sqlText)

  override def parseTableSchema(sqlText: String): StructType = delegate.parseTableSchema(sqlText)

  override def parseDataType(sqlText: String): DataType = delegate.parseDataType(sqlText)

  /**
   * SPARK-37266 Added [[parseQuery]] to [[ParserInterface]] in Spark 3.3.0.
   * Don't mark this as override for backward compatibility
   */
  def parseQuery(sqlText: String): LogicalPlan = sparkExtendedParser.parseQuery(sqlText)

  def parseRawDataType(sqlText : String) : DataType = {
    throw new UnsupportedOperationException(s"Unsupported parseRawDataType method")
  }

  /**
   * Added [[parseMultipartIdentifier]] to [[ParserInterface]] in Spark 3.0.0.
   * Don't mark this as override for backward compatibility
   */
  def parseMultipartIdentifier(sqlText: String): Seq[String] = sparkExtendedParser.parseMultipartIdentifier(sqlText)

  protected def parse[T](command: String)(toResult: HoodieSqlCommonParser => T): T = {
    logDebug(s"Parsing command: $command")

    val lexer = new HoodieSqlCommonLexer(new UpperCaseCharStream(CharStreams.fromString(command)))
    lexer.removeErrorListeners()
    lexer.addErrorListener(ParseErrorListener)

    val tokenStream = new CommonTokenStream(lexer)
    val parser = new HoodieSqlCommonParser(tokenStream)
    parser.removeErrorListeners()
    parser.addErrorListener(ParseErrorListener)

    try {
      try {
        // first, try parsing with potentially faster SLL mode
        parser.getInterpreter.setPredictionMode(PredictionMode.SLL)
        toResult(parser)
      }
      catch {
        case e: ParseCancellationException =>
          // if we fail, parse with LL mode
          tokenStream.seek(0) // rewind input stream
          parser.reset()

          // Try Again.
          parser.getInterpreter.setPredictionMode(PredictionMode.LL)
          toResult(parser)
      }
    }
    catch {
      case e: ParseException if e.command.isDefined =>
        throw e
      case e: ParseException =>
        throw e.withCommand(command)
      case e: AnalysisException =>
        val position = Origin(e.line, e.startPosition)
        throw sparkAdapter.newParseException(Option(command), e, position, position)
    }
  }

  def parseRoutineParam(sqlText: String): StructType = throw new UnsupportedOperationException()
}

object HoodieCommonSqlParser {

  /** Shorter statements spend too little time unescaping literals to be worth copying the conf. */
  private[parser] val LITERALS_AS_WRITTEN_MIN_LENGTH = 1024

  /**
   * Runs `parse` with `spark.sql.parser.escapedStringLiterals` set for this thread only, when that
   * cannot change the value of any string literal in `sqlText`.
   *
   * Spark unescapes every string literal it parses, trying several regexes at each character. For
   * a long literal that is most of the parse: a vector search query passes its 1024-float query
   * vector as one ~20 KB string, and unescaping it takes ~70% of the driver's parse. With the
   * setting on, Spark keeps the text between the quotes as written instead.
   *
   * The two give the same value unless a literal holds a backslash escape or is a raw literal
   * (`r'...'`, which the setting would keep with its prefix). [[literalsUnescapeToThemselves]]
   * also rules out what could add either before the text is lexed (`${var}` substitution) or
   * read differently on another Spark version (doubled quotes). It covers the whole text,
   * comments and identifiers included, so it can only be too strict.
   *
   * The setting is applied to a copy of the conf through [[SQLConf.withExistingConf]], so the
   * session's conf and other threads are unaffected. A task's read-only conf cannot be copied, so
   * there the statement is parsed as before.
   */
  private[parser] def withLiteralsAsWritten[T](sqlText: String)(parse: => T): T = {
    val conf = SQLConf.get
    if (sqlText.length < LITERALS_AS_WRITTEN_MIN_LENGTH || conf.escapedStringLiterals
      || conf.isInstanceOf[ReadOnlySQLConf] || !literalsUnescapeToThemselves(sqlText)) {
      parse
    } else {
      SQLConf.withExistingConf(literalsAsWritten(conf))(parse)
    }
  }

  /**
   * `conf` with string literals kept as written. Copies the settings map as it is: `SQLConf.clone`
   * would re-validate every setting and log a warning for each deprecated one, on every query.
   */
  private[parser] def literalsAsWritten(conf: SQLConf): SQLConf = {
    val asWritten = new SQLConf
    conf.settings.synchronized {
      asWritten.settings.putAll(conf.settings)
    }
    asWritten.settings.put(SQLConf.ESCAPED_STRING_LITERALS.key, "true")
    asWritten
  }

  /**
   * True when `sqlText` has no backslash, no `r` or `R` directly before a quote, no `${` and no
   * doubled quote (`''` or `""`).
   */
  private[parser] def literalsUnescapeToThemselves(sqlText: String): Boolean = {
    var i = 0
    var plain = true
    while (plain && i < sqlText.length) {
      val c = sqlText.charAt(i)
      val next = if (i + 1 < sqlText.length) sqlText.charAt(i + 1) else ' '
      plain = c != '\\' &&
        !((c == 'r' || c == 'R') && (next == '\'' || next == '"')) &&
        !(c == '$' && next == '{') &&
        !((c == '\'' || c == '"') && next == c)
      i += 1
    }
    plain
  }
}

/**
 * Fork from `org.apache.spark.sql.catalyst.parser.UpperCaseCharStream`.
 */
class UpperCaseCharStream(wrapped: CodePointCharStream) extends CharStream {
  override def consume(): Unit = wrapped.consume
  override def getSourceName(): String = wrapped.getSourceName
  override def index(): Int = wrapped.index
  override def mark(): Int = wrapped.mark
  override def release(marker: Int): Unit = wrapped.release(marker)
  override def seek(where: Int): Unit = wrapped.seek(where)
  override def size(): Int = wrapped.size

  override def getText(interval: Interval): String = {
    // ANTLR 4.7's CodePointCharStream implementations have bugs when
    // getText() is called with an empty stream, or intervals where
    // the start > end. See
    // https://github.com/antlr/antlr4/commit/ac9f7530 for one fix
    // that is not yet in a released ANTLR artifact.
    if (size() > 0 && (interval.b - interval.a >= 0)) {
      wrapped.getText(interval)
    } else {
      ""
    }
  }
  // scalastyle:off
  override def LA(i: Int): Int = {
    // scalastyle:on
    val la = wrapped.LA(i)
    if (la == 0 || la == IntStream.EOF) la
    else Character.toUpperCase(la)
  }
}
