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

package org.apache.hudi

import org.apache.spark.sql.catalyst.expressions.{Add, AttributeReference, BitwiseOr, Cast, DateAdd, DateDiff, DateFormatClass, DateSub, DayOfMonth, Divide, Exp, Expression, FromUnixTime, FromUTCTimestamp, GetTimestamp, Length, Literal, Log, Lower, Multiply, ParseToDate, ParseToTimestamp, Rand, ShiftLeft, ShiftRight, Sqrt, Substring, Subtract, ToUnixTimestamp, ToUTCTimestamp, TruncDate, UnaryMinus, UnixTimestamp, Upper}
import org.apache.spark.sql.hudi.dataskipping.{ColumnStatsSource, TermRange}
import org.apache.spark.sql.types.{BinaryType, BooleanType, ByteType, DataType, DateType, Decimal, DecimalType, DoubleType, FloatType, IntegerType, LongType, ShortType, StringType, TimestampType}
import org.junit.jupiter.api.Assertions.{assertEquals, assertTrue}
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.Test

/**
 * Branch coverage for the order-preserving rule table in
 * [[org.apache.spark.sql.hudi.dataskipping.RangeRules]]. This is what lets data skipping map a
 * transformed column reference back to its source attribute, so each case is pinned to the exact
 * source [[AttributeReference]] it must recover, and non-order-preserving shapes must not match.
 */
class TestHoodieCatalystExpressionUtils extends SparkAdapterSupport {

  private val intAttr = AttributeReference("i", IntegerType)()
  private val strAttr = AttributeReference("s", StringType)()
  private val dblAttr = AttributeReference("d", DoubleType)()
  private val fltAttr = AttributeReference("f", FloatType)()
  private val dateAttr = AttributeReference("dt", DateType)()
  private val longAttr = AttributeReference("l", LongType)()
  private val decAttr = AttributeReference("dec", DecimalType(10, 2))()
  private val tsAttr = AttributeReference("ts", TimestampType)()
  private val boolAttr = AttributeReference("b", BooleanType)()
  private val binAttr = AttributeReference("bin", BinaryType)()
  // TimestampNTZType is private[spark] on Spark 3.3, where TIMESTAMP_NTZ is unsupported, so it is
  // parsed from DDL and only built on Spark 3.4+.
  private lazy val ntzAttr = AttributeReference("ntz", DataType.fromDDL("timestamp_ntz"))()

  /**
   * The column `expr` is ranged through, found by the production range walk ([[TermRange.derive]])
   * with one of its columns indexed at a time.
   */
  private def matched(expr: Expression): Option[AttributeReference] =
    expr.collect { case attrRef: AttributeReference => attrRef }.distinct
      .find(attrRef => TermRange.derive(expr, ColumnStatsSource(Seq(attrRef.name))).isDefined)

  /**
   * Whether the range of `expr` over `attr` is guarded, i.e. a NULL bound means unknown and keeps the
   * file; `None` if it has no range.
   */
  private def guarded(expr: Expression, attr: AttributeReference): Option[Boolean] =
    TermRange.derive(expr, ColumnStatsSource(Seq(attr.name))).map(_.nullBoundIsUnknown)

  @Test
  def testIdentityAttributeMatches(): Unit = {
    assertEquals(Some(intAttr), matched(intAttr))
  }

  @Test
  def testArithmeticTransformationsPreserveOrdering(): Unit = {
    assertEquals(Some(dblAttr), matched(Add(dblAttr, Literal(1.0d))))
    assertEquals(Some(dblAttr), matched(Add(Literal(1.0d), dblAttr)))
    assertEquals(Some(dblAttr), matched(Multiply(dblAttr, Literal(2.0d))))
    assertEquals(Some(dblAttr), matched(Multiply(Literal(2.0d), dblAttr)))
    assertEquals(Some(intAttr), matched(Divide(intAttr, Literal(2))))
    assertEquals(Some(longAttr), matched(ShiftRight(longAttr, Literal(2))))
  }

  @Test
  def testBitwiseOrDoesNotPreserveOrdering(): Unit = {
    // 1 < 2, but 1 | 2 = 3 > 2 | 2 = 2, whichever side the constant is on.
    assertEquals(None, matched(BitwiseOr(intAttr, Literal(2))))
    assertEquals(None, matched(BitwiseOr(Literal(2), intAttr)))
    assertEquals(None, matched(BitwiseOr(intAttr, intAttr)))
  }

  @Test
  def testOverflowingArithmeticIsGuarded(): Unit = {
    // Integral results wrap around on overflow in non-ANSI mode (for ex, Long.MaxValue * 2 = -2), so
    // the range is guarded per file on not overflowing.
    assertEquals(Some(true), guarded(Add(intAttr, Literal(1)), intAttr))
    assertEquals(Some(true), guarded(Add(Literal(-1), intAttr), intAttr))
    assertEquals(Some(true), guarded(Add(longAttr, Literal(1L)), longAttr))
    assertEquals(Some(true), guarded(Multiply(intAttr, Literal(2)), intAttr))
    assertEquals(Some(true), guarded(Multiply(Literal(2L), longAttr), longAttr))
    assertEquals(Some(true), guarded(ShiftLeft(intAttr, Literal(1)), intAttr))
    assertEquals(Some(true), guarded(ShiftLeft(longAttr, Literal(65)), longAttr))
    // The other operand must still be constant, and an integral factor positive.
    assertEquals(None, guarded(Add(intAttr, Rand(Literal(0L))), intAttr))
    assertEquals(None, guarded(Multiply(intAttr, Literal(-2)), intAttr))
    assertEquals(None, guarded(Multiply(intAttr, Literal(0)), intAttr))
    assertEquals(None, guarded(ShiftLeft(intAttr, intAttr), intAttr))
    // An unresolved constant outside the result type has no limits within it.
    assertEquals(None, guarded(Add(intAttr, Literal(Long.MaxValue)), intAttr))
    assertEquals(None, guarded(Multiply(intAttr, Literal(Long.MaxValue)), intAttr))
    // Decimal results overflow into NULL (or throw in ANSI mode), so the range is partial: a NULL
    // bound is unknown and keeps the file. A float / double quotient saturates instead.
    assertEquals(Some(true), guarded(Add(decAttr, Literal(Decimal(1), DecimalType(10, 2))), decAttr))
    assertEquals(Some(true), guarded(Multiply(decAttr, Literal(Decimal(2), DecimalType(10, 2))), decAttr))
    assertEquals(Some(true), guarded(Divide(decAttr, Literal(Decimal(2), DecimalType(10, 2))), decAttr))
    assertEquals(Some(false), guarded(Divide(dblAttr, Literal(2.0d)), dblAttr))
    // Float and double results saturate to infinity instead, keeping the ordering without a guard.
    assertEquals(Some(false), guarded(Add(fltAttr, Literal(1.0f)), fltAttr))
    assertEquals(Some(false), guarded(Multiply(Literal(2.0f), fltAttr), fltAttr))
    assertEquals(Some(false), guarded(Add(Cast(longAttr, DoubleType), Literal(1.0d)), longAttr))
    // A date adds or subtracts its int number of days, which wraps around in either mode, so the range
    // is guarded too, with int limits for a smallint number of days as well.
    assertEquals(Some(true), guarded(DateAdd(dateAttr, Literal(1)), dateAttr))
    assertEquals(Some(true), guarded(DateAdd(dateAttr, Literal(1.toShort)), dateAttr))
    assertEquals(Some(true), guarded(DateSub(dateAttr, Literal(Int.MinValue)), dateAttr))
    assertEquals(Some(true), guarded(DateDiff(dateAttr, Literal(java.sql.Date.valueOf("2022-03-07"))), dateAttr))
    // An unresolved number of days outside an int has no limits within it.
    assertEquals(None, guarded(DateAdd(dateAttr, Literal(Long.MaxValue)), dateAttr))
  }

  @Test
  def testMultiplyDivideRequirePositiveLiteralFactor(): Unit = {
    // Negative factors reverse ordering.
    assertEquals(None, matched(Multiply(dblAttr, Literal(-1.0d))))
    assertEquals(None, matched(Multiply(Literal(-1.0d), dblAttr)))
    assertEquals(None, matched(Divide(dblAttr, Literal(Decimal(-2), DecimalType(1, 0)))))
    // Zero collapses ordering and makes division undefined.
    assertEquals(None, matched(Multiply(dblAttr, Literal(0.0d))))
    assertEquals(None, matched(Divide(dblAttr, Literal(0.0d))))
    // NaN fails the positive check; typed null literals carry a null value.
    assertEquals(None, matched(Multiply(dblAttr, Literal(Double.NaN))))
    // Infinite factors can yield NaN (0 * Infinity, Infinity / Infinity).
    assertEquals(None, matched(Multiply(dblAttr, Literal(Double.PositiveInfinity))))
    assertEquals(None, matched(Multiply(Literal(Float.PositiveInfinity), dblAttr)))
    assertEquals(None, matched(Divide(dblAttr, Literal(Double.PositiveInfinity))))
    assertEquals(None, matched(Multiply(dblAttr, Literal(null, DoubleType))))
    // Non-literal factors are not matched, even when reference-free or the column itself.
    assertEquals(None, matched(Multiply(dblAttr, Add(Literal(1.0d), Literal(1.0d)))))
    assertEquals(None, matched(Multiply(dblAttr, dblAttr)))
    // Strictly positive literals of any numeric type match in the supported operand positions.
    assertEquals(Some(dblAttr), matched(Multiply(dblAttr, Literal(2.5d))))
    assertEquals(Some(fltAttr), matched(Multiply(Literal(3.0f), fltAttr)))
    assertEquals(Some(dblAttr), matched(Divide(dblAttr, Literal(Decimal(2), DecimalType(1, 0)))))
  }

  @Test
  def testAddRequiresConstantOtherOperand(): Unit = {
    // A + A * -2 = -A reverses ordering, so an operand referencing the column must not match.
    assertEquals(None, matched(Add(dblAttr, Multiply(dblAttr, Literal(-2.0d)))))
    assertEquals(None, matched(Add(Multiply(dblAttr, Literal(-2.0d)), dblAttr)))
    assertEquals(None, matched(Add(dblAttr, dblAttr)))
    // Data skipping re-evaluates the operand against the min/max bounds, so it must be a constant.
    assertEquals(None, matched(Add(dblAttr, Rand(Literal(0L)))))
    assertEquals(None, matched(Add(Rand(Literal(0L)), dblAttr)))
    // An infinite addend maps the opposite infinity to NaN (-Infinity + Infinity), which sorts above
    // every number; a NaN or null addend is not finite either.
    assertEquals(None, matched(Add(dblAttr, Literal(Double.PositiveInfinity))))
    assertEquals(None, matched(Add(Literal(Float.NegativeInfinity), fltAttr)))
    assertEquals(None, matched(Add(dblAttr, Literal(Double.NaN))))
    assertEquals(None, matched(Add(dblAttr, Literal(null, DoubleType))))
    // A foldable addend is evaluated, as the optimizer would fold it into a literal.
    assertEquals(Some(dblAttr), matched(Add(dblAttr, Add(Literal(1.0d), Literal(2.0d)))))
  }

  @Test
  def testUnaryMathTransformationsPreserveOrdering(): Unit = {
    assertEquals(Some(dblAttr), matched(Exp(dblAttr)))
    assertEquals(Some(dblAttr), matched(Log(dblAttr)))
  }

  @Test
  def testDateTransformationsPreserveOrdering(): Unit = {
    assertEquals(Some(dateAttr), matched(DateAdd(dateAttr, Literal(1))))
    assertEquals(Some(dateAttr), matched(DateSub(dateAttr, Literal(1))))
    // DateDiff(end, start) = end - start preserves the ordering of its end date.
    assertEquals(Some(dateAttr), matched(DateDiff(dateAttr, Literal(java.sql.Date.valueOf("2022-03-07")))))
  }

  @Test
  def testDateArithmeticAndShiftRightRequireConstantOtherOperand(): Unit = {
    // date_add(d, dayofmonth(d)) maps 2024-01-31 to 2024-03-02, past the 2024-02-02 of the later
    // 2024-02-01, so an operand referencing the column must not match.
    assertEquals(None, matched(DateAdd(dateAttr, DayOfMonth(dateAttr))))
    assertEquals(None, matched(DateSub(dateAttr, UnaryMinus(DayOfMonth(dateAttr)))))
    assertEquals(None, matched(DateDiff(dateAttr, TruncDate(dateAttr, Literal("MM")))))
    // A bigint shifts by the low 6 bits of the amount: shiftright(64, 64) = 64 > shiftright(65, 65) = 32.
    assertEquals(None, matched(ShiftRight(longAttr, longAttr)))
    // Data skipping re-evaluates the operand against the min/max bounds, so it must be a constant.
    assertEquals(None, matched(DateAdd(dateAttr, Cast(Rand(Literal(0L)), IntegerType))))
    assertEquals(None, matched(ShiftRight(longAttr, Cast(Rand(Literal(0L)), IntegerType))))
    // A foldable operand is accepted, as the optimizer would fold it into a literal.
    assertEquals(Some(dateAttr), matched(DateAdd(dateAttr, Add(Literal(1), Literal(2)))))
    assertEquals(Some(dateAttr), matched(DateSub(dateAttr, Add(Literal(1), Literal(2)))))
    assertEquals(Some(longAttr), matched(ShiftRight(longAttr, Add(Literal(1), Literal(2)))))
  }

  @Test
  def testPrefixSubstringTransformationsPreserveOrdering(): Unit = {
    // Left is RuntimeReplaceable: the optimizer replaces left(s, n) with Substring(s, 1, n), so the
    // pre-optimizer Left shape is not matched while its replacement is.
    val leftExpr = new org.apache.spark.sql.catalyst.expressions.Left(strAttr, Literal(2))
    assertEquals(None, matched(leftExpr))
    assertTrue(leftExpr.replacement.isInstanceOf[Substring])
    assertEquals(Some(strAttr), matched(leftExpr.replacement))

    // Direct 3-arg and 2-arg (len = Int.MaxValue) prefix Substring are total and unguarded.
    assertEquals(Some(false), guarded(Substring(strAttr, Literal(1), Literal(2)), strAttr))
    assertEquals(Some(strAttr), matched(new Substring(strAttr, Literal(1))))
    // Foldable position 1 and foldable constant lengths (including <= 0) are accepted.
    assertEquals(Some(strAttr), matched(Substring(strAttr, Add(Literal(0), Literal(1)), Add(Literal(1), Literal(1)))))
    assertEquals(Some(strAttr), matched(Substring(strAttr, Literal(1), Literal(0))))
    assertEquals(Some(strAttr), matched(Substring(strAttr, Literal(1), Literal(-1))))
    // Binary columns compare by bytes as default strings do.
    assertEquals(Some(binAttr), matched(Substring(binAttr, Literal(1), Literal(2))))

    // Positions > 1, negative, or non-constant drop leading characters or vary per row and break ordering.
    assertEquals(None, matched(Substring(strAttr, Literal(2), Literal(2))))
    assertEquals(None, matched(Substring(strAttr, Literal(-2), Literal(2))))
    assertEquals(None, matched(Substring(strAttr, Length(strAttr), Literal(2))))
    assertEquals(None, matched(Substring(strAttr, Cast(Rand(Literal(0L)), IntegerType), Literal(2))))
    // Spark SQL treats position 0 like 1, and a null position yields null; both are conservatively rejected.
    assertEquals(None, matched(Substring(strAttr, Literal(0), Literal(2))))
    assertEquals(None, matched(Substring(strAttr, Literal(null, IntegerType), Literal(2))))

    // substring(s, 1, length(s) - 1) maps 'ab' to 'a', but the larger 'b' to '', so a length
    // referencing the column or non-deterministic must not match; null length is also rejected.
    assertEquals(None, matched(Substring(strAttr, Literal(1), Subtract(Length(strAttr), Literal(1)))))
    assertEquals(None, matched(Substring(strAttr, Literal(1), Cast(Rand(Literal(0L)), IntegerType))))
    assertEquals(None, matched(Substring(strAttr, Literal(1), Literal(null, IntegerType))))

    // Non-string/non-binary input is rejected.
    assertEquals(None, matched(Substring(intAttr, Literal(1), Literal(2))))
    if (HoodieSparkUtils.gteqSpark4_0) {
      // Collated strings do not preserve collation order under prefix truncation.
      val unicode = StringType.getClass.getMethod("apply", classOf[String])
        .invoke(StringType, "UNICODE").asInstanceOf[DataType]
      assertEquals(None, matched(Substring(AttributeReference("cs", unicode)(), Literal(1), Literal(1))))
    }
  }

  @Test
  def testUtcTimestampConversionsRequireFixedOffsetZone(): Unit = {
    // A zone with DST runs local time backwards across a fall-back and shifts the spring-forward gap.
    assertEquals(None, matched(FromUTCTimestamp(tsAttr, Literal("America/New_York"))))
    assertEquals(None, matched(ToUTCTimestamp(tsAttr, Literal("America/New_York"))))
    // A fixed-offset zone shifts every timestamp by the same amount.
    assertEquals(Some(tsAttr), matched(FromUTCTimestamp(tsAttr, Literal("+08:00"))))
    assertEquals(Some(tsAttr), matched(ToUTCTimestamp(tsAttr, Literal("UTC"))))
    // Zones are resolved the way Spark evaluates them: Etc/GMT+5 is a fixed -05:00, and +8:00 is +08:00.
    assertEquals(Some(tsAttr), matched(FromUTCTimestamp(tsAttr, Literal("Etc/GMT+5"))))
    assertEquals(Some(tsAttr), matched(ToUTCTimestamp(tsAttr, Literal("+8:00"))))
    // Non-literal, null and unknown zones are not matched.
    assertEquals(None, matched(FromUTCTimestamp(tsAttr, strAttr)))
    assertEquals(None, matched(FromUTCTimestamp(tsAttr, Literal(null, StringType))))
    assertEquals(None, matched(ToUTCTimestamp(tsAttr, Literal("Not/AZone"))))
    // A zone with historical offset changes but no DST is not fixed-offset either; GMT+8 is.
    assertEquals(None, matched(FromUTCTimestamp(tsAttr, Literal("Asia/Kolkata"))))
    assertEquals(Some(tsAttr), matched(ToUTCTimestamp(tsAttr, Literal("GMT+8"))))
  }

  @Test
  def testDateParsingTransformationsPreserveOrdering(): Unit = {
    // to_date / to_timestamp reach data skipping as their replacement: GetTimestamp, whose arity
    // differs across Spark versions, so DateTimeFormatRule matches it by type. The ParseTo* 2-arg
    // auxiliary constructors are stable on all profiles, letting this pin that match everywhere
    def toTimestamp(input: Expression, format: String): Expression =
      new ParseToTimestamp(input, Literal(format)).withTimeZone("UTC").asInstanceOf[ParseToTimestamp].replacement
    def toDate(input: Expression, format: String): Expression =
      new ParseToDate(input, Literal(format)).withTimeZone("UTC").asInstanceOf[ParseToDate].replacement

    assertTrue(toTimestamp(strAttr, "yyyy-MM-dd").isInstanceOf[GetTimestamp])
    assertEquals(Some(strAttr), matched(toTimestamp(strAttr, "yyyy-MM-dd HH:mm:ss")))
    // to_date wraps GetTimestamp in a cast to date; the range walks through both
    assertEquals(Some(strAttr), matched(toDate(strAttr, "yyyy-MM-dd")))
    // The pre-optimizer shapes are not matched: production filters are optimized first
    assertEquals(None, matched(new ParseToDate(strAttr, Literal("yyyy-MM-dd"))))
    // Lexicographic order of 'MM/dd/yyyy' or unpadded strings is not chronological
    assertEquals(None, matched(toTimestamp(strAttr, "MM/dd/yyyy")))
    assertEquals(None, matched(toDate(strAttr, "yyyy-M-d")))
    // Converting a timestamp or date does not use the format
    assertEquals(Some(tsAttr), matched(toTimestamp(tsAttr, "MM/dd/yyyy")))
    assertEquals(Some(dateAttr), matched(toTimestamp(dateAttr, "MM/dd/yyyy")))

    // unix_timestamp and to_unix_timestamp take the same guards (parity, #19481)
    assertEquals(Some(strAttr), matched(UnixTimestamp(strAttr, Literal("yyyy-MM-dd"), Some("UTC"))))
    assertEquals(Some(strAttr), matched(ToUnixTimestamp(strAttr, Literal("yyyy-MM-dd"), Some("UTC"))))
    assertEquals(None, matched(UnixTimestamp(strAttr, Literal("MM/dd/yyyy"), Some("UTC"))))
    assertEquals(None, matched(ToUnixTimestamp(strAttr, Literal("MM/dd/yyyy"), Some("UTC"))))
    // A time-of-day parse is refused in a zone with a spring-forward gap, a date-only one is not
    assertEquals(None, matched(UnixTimestamp(strAttr, Literal("yyyy-MM-dd HH:mm:ss"), Some("America/Los_Angeles"))))
    assertEquals(Some(strAttr), matched(UnixTimestamp(strAttr, Literal("yyyy-MM-dd"), Some("America/Los_Angeles"))))
    // No time zone, no step
    assertEquals(None, matched(UnixTimestamp(strAttr, Literal("yyyy-MM-dd"), None)))
    assertEquals(Some(tsAttr), matched(UnixTimestamp(tsAttr, Literal("MM/dd/yyyy"), Some("UTC"))))
  }

  @Test
  def testDateFormattingPreservesOrdering(): Unit = {
    assertEquals(Some(tsAttr), matched(DateFormatClass(tsAttr, Literal("yyyy-MM-dd HH:mm"), Some("UTC"))))
    assertEquals(None, matched(DateFormatClass(tsAttr, Literal("MM/dd/yyyy"), Some("UTC"))))
    assertEquals(Some(longAttr), matched(FromUnixTime(longAttr, Literal("yyyy-MM-dd HH:mm:ss"), Some("UTC"))))
    assertEquals(None, matched(FromUnixTime(longAttr, Literal("dd-MM-yyyy"), Some("UTC"))))
  }

  @Test
  def testTimeOfDayPatternsRequireFixedOffsetSessionZone(): Unit = {
    val newYork = Some("America/New_York")
    // Every allowlisted time-of-day pattern renders the local time, which runs backwards across a DST fall-back of
    // the session zone, and keeps the ordering in a session zone whose offset never changes.
    Seq("yyyy-MM-dd HH", "yyyy-MM-dd HH:mm", "yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd HH:mm:ss.SSS", "yyyy-MM-dd'T'HH:mm:ss",
      "yyyy-MM-dd'T'HH:mm:ss.SSS", "yyyyMMddHHmmss", "yyyy/MM/dd HH:mm:ss").foreach { pattern =>
      assertEquals(None, matched(DateFormatClass(tsAttr, Literal(pattern), newYork)), pattern)
      assertEquals(None, matched(FromUnixTime(longAttr, Literal(pattern), newYork)), pattern)
      assertEquals(Some(tsAttr), matched(DateFormatClass(tsAttr, Literal(pattern), Some("UTC"))), pattern)
      assertEquals(Some(longAttr), matched(FromUnixTime(longAttr, Literal(pattern), Some("+08:00"))), pattern)
    }
    // Every allowlisted date-only pattern renders the local date, which never runs backwards in New York.
    Seq("yyyy", "yyyy-MM", "yyyy-MM-dd", "yyyyMMdd", "yyyy/MM/dd").foreach { pattern =>
      assertEquals(Some(tsAttr), matched(DateFormatClass(tsAttr, Literal(pattern), newYork)), pattern)
      assertEquals(Some(longAttr), matched(FromUnixTime(longAttr, Literal(pattern), newYork)), pattern)
    }
    // In America/St_Johns the local date has run backwards, so a date-only pattern is guarded per file there.
    assertEquals(Some(tsAttr), matched(DateFormatClass(tsAttr, Literal("yyyy-MM-dd"), Some("America/St_Johns"))))
    // PST resolves to America/Los_Angeles; Kolkata has no DST but historical offset changes.
    assertEquals(None, matched(DateFormatClass(tsAttr, Literal("yyyy-MM-dd HH:mm"), Some("PST"))))
    assertEquals(None, matched(DateFormatClass(tsAttr, Literal("yyyy-MM-dd HH:mm"), Some("Asia/Kolkata"))))
    // A non-literal or null pattern, an unknown zone or an unresolved session zone is not matched.
    assertEquals(None, matched(DateFormatClass(tsAttr, strAttr, newYork)))
    assertEquals(None, matched(DateFormatClass(tsAttr, Literal(null, StringType), newYork)))
    assertEquals(None, matched(DateFormatClass(tsAttr, Literal("yyyy-MM-dd HH:mm"), Some("Not/AZone"))))
    assertEquals(None, matched(DateFormatClass(tsAttr, Literal("yyyy-MM-dd HH:mm"), None)))
    assertEquals(None, matched(FromUnixTime(longAttr, Literal("yyyy-MM-dd"), None)))
  }

  @Test
  def testUpCastPreservesOrderingButNumericToStringDoesNot(): Unit = {
    // Widening a numeric column preserves ordering, so the source attribute is recovered.
    assertEquals(Some(intAttr), matched(Cast(intAttr, LongType)))
    // Casting a numeric column to string can reorder values, so it must not match.
    assertEquals(None, matched(Cast(intAttr, StringType)))
    // A narrowing numeric cast wraps around in non-ANSI mode and does not preserve ordering.
    assertEquals(None, matched(Cast(longAttr, IntegerType)))
  }

  @Test
  def testNumericCastOrderingFollowsUpCastRules(): Unit = {
    // Widening precedence casts preserve ordering, including lossy-but-monotonic long to float.
    assertEquals(Some(intAttr), matched(Cast(intAttr, DoubleType)))
    assertEquals(Some(longAttr), matched(Cast(longAttr, FloatType)))
    // Decimal widening is an up-cast; narrowing precision overflows into NULL.
    assertEquals(Some(decAttr), matched(Cast(decAttr, DecimalType(12, 2))))
    assertEquals(None, matched(Cast(decAttr, DecimalType(8, 2))))
    // Decimal to float/double rounds monotonically and is allowed explicitly.
    assertEquals(Some(decAttr), matched(Cast(decAttr, DoubleType)))
    assertEquals(Some(decAttr), matched(Cast(decAttr, FloatType)))
    // Cast.canUpCast rejects double to float even though rounding is weakly monotonic; the
    // conservative answer only costs pruning opportunity.
    assertEquals(None, matched(Cast(dblAttr, FloatType)))
  }

  @Test
  def testTimestampToNumericCastOrdering(): Unit = {
    // Epoch seconds fit bigint and floating-point targets.
    assertEquals(Some(tsAttr), matched(Cast(tsAttr, LongType)))
    assertEquals(Some(tsAttr), matched(Cast(tsAttr, DoubleType)))
    assertEquals(Some(tsAttr), matched(Cast(tsAttr, FloatType)))
    // Narrower integral targets wrap around and decimals overflow into NULL.
    assertEquals(None, matched(Cast(tsAttr, IntegerType)))
    assertEquals(None, matched(Cast(tsAttr, ShortType)))
    assertEquals(None, matched(Cast(tsAttr, ByteType)))
    assertEquals(None, matched(Cast(tsAttr, DecimalType(10, 2))))
  }

  @Test
  def testTimestampToStringAndCastsToBooleanDoNotPreserveOrdering(): Unit = {
    // Timestamps format in the session time zone, which repeats local time across a DST fall-back.
    assertEquals(None, matched(Cast(tsAttr, StringType)))
    // Casting to boolean collapses every non-zero or "true"-like value to true.
    assertEquals(None, matched(Cast(intAttr, BooleanType)))
    assertEquals(None, matched(Cast(dblAttr, BooleanType)))
    assertEquals(None, matched(Cast(strAttr, BooleanType)))
    assertEquals(None, matched(Cast(tsAttr, BooleanType)))
    // Identity boolean cast and boolean to numeric (false < true, 0 < 1) keep the ordering.
    assertEquals(Some(boolAttr), matched(Cast(boolAttr, BooleanType)))
    assertEquals(Some(boolAttr), matched(Cast(boolAttr, IntegerType)))
  }

  @Test
  def testCollationChangingStringCastsDoNotPreserveOrdering(): Unit = {
    assumeTrue(HoodieSparkUtils.gteqSpark4_0, "String collations only exist on Spark 4.x")
    // StringType("UTF8_LCASE") is a Spark 4 API, so it is obtained reflectively to keep this
    // file compiling against the Spark 3 profiles.
    val lcase = StringType.getClass.getMethod("apply", classOf[String])
      .invoke(StringType, "UTF8_LCASE").asInstanceOf[DataType]
    val collatedAttr = AttributeReference("cs", lcase)()
    // Changing collation changes the sort order, in either direction.
    assertEquals(None, matched(Cast(collatedAttr, StringType)))
    assertEquals(None, matched(Cast(strAttr, lcase)))
    // Collated strings and numbers re-order each other like default strings do.
    assertEquals(None, matched(Cast(collatedAttr, IntegerType)))
    assertEquals(None, matched(Cast(intAttr, lcase)))
    // Any other source cast to a collated string is rejected too, binary bounds being in byte order.
    assertEquals(None, matched(Cast(binAttr, lcase)))
    assertEquals(None, matched(Cast(dateAttr, lcase)))
    // A collated string cast to any non-string type is rejected, for ex binary compares bytes.
    assertEquals(None, matched(Cast(collatedAttr, BinaryType)))
    assertEquals(None, matched(Cast(collatedAttr, DateType)))
    // The default string still casts to binary, which keeps its byte order.
    assertEquals(Some(strAttr), matched(Cast(strAttr, BinaryType)))
    // A collation-preserving cast keeps the ordering.
    assertEquals(Some(collatedAttr), matched(Cast(collatedAttr, lcase)))
  }

  @Test
  def testCastsOutsideTheAllowlistDoNotPreserveOrdering(): Unit = {
    // Dates and booleans only cast to the explicitly allowed targets; DECIMAL(1, 1) cannot hold true.
    assertEquals(None, matched(Cast(dateAttr, StringType)))
    assertEquals(None, matched(Cast(dateAttr, IntegerType)))
    assertEquals(None, matched(Cast(boolAttr, DecimalType(1, 1))))
    // A date maps to the start of its day.
    assertEquals(Some(dateAttr), matched(Cast(dateAttr, TimestampType)))
    // A timestamp's local date runs backwards where the clocks fell back across midnight, so it is
    // ranged with a per-file guard there (America/St_Johns), and not at all without a time zone.
    assertEquals(Some(false), guarded(Cast(tsAttr, DateType, Some("UTC")), tsAttr))
    assertEquals(Some(true), guarded(Cast(tsAttr, DateType, Some("America/St_Johns")), tsAttr))
    assertEquals(None, matched(Cast(tsAttr, DateType)))
    // The default string and binary both compare by bytes.
    assertEquals(Some(binAttr), matched(Cast(binAttr, StringType)))
    // Boolean to bigint keeps false < true as 0 < 1, and an identity cast is always allowed.
    assertEquals(Some(boolAttr), matched(Cast(boolAttr, LongType)))
    assertEquals(Some(intAttr), matched(Cast(intAttr, IntegerType)))
    // Unpadded strings sort differently from what they parse to ("2022-1-5" > "2022-01-10").
    assertEquals(None, matched(Cast(strAttr, DateType)))
    assertEquals(None, matched(Cast(strAttr, TimestampType)))
    if (HoodieSparkUtils.gteqSpark3_4) {
      // Converting between timestamp and timestamp_ntz shifts local times in the DST spring-forward gap.
      assertEquals(None, matched(Cast(tsAttr, ntzAttr.dataType)))
      assertEquals(None, matched(Cast(ntzAttr, TimestampType)))
      assertEquals(None, matched(Cast(strAttr, ntzAttr.dataType)))
      // Dates map to the start of the day and back without a time zone shift.
      assertEquals(Some(dateAttr), matched(Cast(dateAttr, ntzAttr.dataType)))
      assertEquals(Some(ntzAttr), matched(Cast(ntzAttr, DateType)))
    }
  }

  @Test
  def testNestedComposition(): Unit = {
    assertEquals(Some(dblAttr), matched(Add(Multiply(dblAttr, Literal(2.0d)), Literal(3.0d))))
  }

  @Test
  def testNonOrderPreservingExpressionsDoNotMatch(): Unit = {
    // DateDiff(end, start) = end - start reverses the ordering of its start date.
    assertEquals(None, matched(DateDiff(Literal(java.sql.Date.valueOf("2022-03-09")), dateAttr)))
    // A bare literal carries no attribute.
    assertEquals(None, matched(Literal(5)))
    // No attribute on either operand.
    assertEquals(None, matched(Add(Literal(1), Literal(2))))
    // Sqrt is not one of the whitelisted order-preserving transformations.
    assertEquals(None, matched(Sqrt(dblAttr)))
    // Case folding breaks the binary ordering of strings: "Zebra" < "apple", but lower("Zebra") > "apple".
    assertEquals(None, matched(Lower(strAttr)))
    assertEquals(None, matched(Upper(strAttr)))
  }
}
