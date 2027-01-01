package com.ewoodbury.scarlet.sql

import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.Cell
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * SQL number literals past 18 digits. Scarlet takes the exact value DuckDB takes where a supported
 * kind holds it: an integer a long does not hold is a `WideDecimal` of scale 0, a fraction past 18
 * digits is a `WideDecimal`, and a fraction past 38 digits is a double. Past 38 digits a whole
 * number refuses, naming the literal, and a string literal is never rewritten.
 */
class TestSqlLargeNumberLiterals1496 extends AnyFlatSpec with Matchers:

  ExecutionModuleSupport.initialize()

  private val t = Dataset.fromColumns(Vector(Column.int32("id", Array(1))))

  private def one(sql: String): Vector[Cell] =
    Sql.run(sql, Map("t" -> t)) match
      case QueryResult.Rows(rows) =>
        rows.collect().toList.headOption.map(_.cells).getOrElse(fail(s"no rows: $sql"))
      case QueryResult.Value(_, _) => fail(s"expected rows: $sql")

  private def cell(sql: String): Cell =
    one(sql).headOption.getOrElse(fail(s"no rows: $sql"))

  private def duck(expression: String): (String, AnyRef) =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val results = statement.executeQuery(s"select typeof($expression)")
        val _ = results.next()
        val kind = String.valueOf(results.getObject(1))
        val values = statement.executeQuery(s"select $expression")
        try
          val _ = values.next()
          (kind, values.getObject(1))
        finally values.close()
      finally statement.close()
    finally connection.close()

  private def refusal(sql: String): IllegalArgumentException =
    try
      val _ = one(sql)
      fail(s"expected refusal: $sql")
    catch case e: IllegalArgumentException => e

  "an 18-digit integer" should "stay an Int64 as DuckDB gives a BIGINT" in {
    cell("select 123456789012345678 from t") shouldBe Cell.Int64(123456789012345678L)
    duck("123456789012345678") shouldBe ("BIGINT", java.lang.Long.valueOf(123456789012345678L))
  }

  "a 19-digit integer that fits a long" should "stay an Int64" in {
    cell("select 1234567890123456789 from t") shouldBe Cell.Int64(1234567890123456789L)
    duck("1234567890123456789")._1 shouldBe "BIGINT"
  }

  "a 20-digit integer" should "be a WideDecimal of scale 0 with the exact value" in {
    cell("select 12345678901234567890 from t") shouldBe
      Cell.WideDecimal(20, 0, new java.math.BigInteger("12345678901234567890"))
    duck("12345678901234567890")._1 shouldBe "HUGEINT"
  }

  "a 38-digit integer" should "be a WideDecimal of scale 0" in {
    cell("select 12345678901234567890123456789012345678 from t") shouldBe
      Cell.WideDecimal(38, 0, new java.math.BigInteger("12345678901234567890123456789012345678"))
    duck("12345678901234567890123456789012345678")._1 shouldBe "HUGEINT"
  }

  "a negative integer past a long" should "be a negated WideDecimal" in {
    cell("select -12345678901234567890 from t") shouldBe
      Cell.WideDecimal(20, 0, new java.math.BigInteger("-12345678901234567890"))
    duck("-12345678901234567890")._1 shouldBe "HUGEINT"
  }

  "the most negative long" should "be a WideDecimal of the same value" in {
    cell("select -9223372036854775808 from t") shouldBe
      Cell.WideDecimal(19, 0, new java.math.BigInteger("-9223372036854775808"))
    duck("-9223372036854775808")._1 shouldBe "BIGINT"
  }

  "leading zeros on a large integer" should "not change the value or the precision" in {
    cell("select 00012345678901234567890 from t") shouldBe
      Cell.WideDecimal(20, 0, new java.math.BigInteger("12345678901234567890"))
  }

  "a fraction past 18 digits" should "be a WideDecimal at DuckDB's DECIMAL(21, 1)" in {
    cell("select 12345678901234567890.5 from t") shouldBe
      Cell.WideDecimal(21, 1, new java.math.BigInteger("123456789012345678905"))
    duck("12345678901234567890.5") shouldBe (
      "DECIMAL(21,1)",
      new java.math.BigDecimal(new java.math.BigInteger("123456789012345678905"), 1),
    )
  }

  "a 38-digit fraction" should "be a WideDecimal at DuckDB's DECIMAL(38, 37)" in {
    cell("select 1.2345678901234567890123456789012345678 from t") shouldBe
      Cell.WideDecimal(38, 37, new java.math.BigInteger("12345678901234567890123456789012345678"))
    duck("1.2345678901234567890123456789012345678")._1 shouldBe "DECIMAL(38,37)"
  }

  "a fraction past 38 digits" should "be a double, as DuckDB gives a DOUBLE" in {
    cell("select 1.23456789012345678901234567890123456789 from t") shouldBe
      Cell.Float64(1.2345678901234567)
    duck("1.23456789012345678901234567890123456789") shouldBe (
      "DOUBLE",
      java.lang.Double.valueOf(1.2345678901234567),
    )
  }

  "a 40-digit integer" should "refuse and name the literal" in {
    val e = refusal("select 9999999999999999999999999999999999999999 from t")
    e.getMessage should include("9999999999999999999999999999999999999999")
    e.getMessage should include("does not fit precision 38")
  }

  "a 39-digit integer past precision 38" should "refuse and name the literal" in {
    val e = refusal("select 123456789012345678901234567890123456789 from t")
    e.getMessage should include("123456789012345678901234567890123456789")
  }

  "small literals" should "keep their existing kinds" in {
    cell("select 1 from t") shouldBe Cell.Int32(1)
    cell("select 1.5 from t") shouldBe Cell.Decimal(2, 1, 15)
    cell("select 2147483648 from t") shouldBe Cell.Int64(2147483648L)
  }

  "a digit run inside a string literal" should "not be rewritten" in {
    cell("select '12345678901234567890' from t") shouldBe Cell.Utf8("12345678901234567890")
  }
