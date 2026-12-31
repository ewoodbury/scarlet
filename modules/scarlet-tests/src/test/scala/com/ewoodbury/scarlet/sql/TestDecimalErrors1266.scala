package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.columnar.internal.{
  DecimalColumn,
  DictUtf8Column,
  Int64Column,
  Validity,
  WideDecimal,
}
import com.ewoodbury.scarlet.core.internal.DecimalRules
import com.ewoodbury.scarlet.core.{ColumnKind, ScarletUnsupportedFailure, ScarletUserFailure}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

class TestDecimalErrors1266 extends AnyFlatSpec with Matchers:

  ExecutionModuleSupport.initialize()

  private val t = Dataset.fromColumns(
    Vector(
      Column.decimal("a", 18, 10, Array(15000000000L, 25000000000L)),
      Column.decimal("b", 18, 10, Array(30000000000L, 40000000000L)),
      Column.utf8("s", Array("99999999999999999.99", "1.5")),
    ),
  )

  private def refused(sql: String): IllegalArgumentException =
    try
      Sql.run(sql, Map("t" -> t)) match
        case QueryResult.Rows(rows) => rows.collect().toList
        case QueryResult.Value(_, _) => fail("expected rows")
      fail(s"expected refusal: $sql")
    catch case e: IllegalArgumentException => e

  "multiplying two decimal(18,10) columns" should "raise a typed unsupported failure" in {
    val left = DecimalColumn.of(18, 10, Array(15000000000L), Validity.allValid(1), 1)
    val right = DecimalColumn.of(18, 10, Array(30000000000L), Validity.allValid(1), 1)
    val e =
      try
        WideDecimal.arithmetic(
          left,
          right,
          ColumnKind.Decimal(18, 20),
          1,
          DecimalRules.Op.Multiply,
        )
        fail("expected a typed unsupported failure")
      catch case e: IllegalArgumentException => e
    e.getClass shouldBe classOf[ScarletUnsupportedFailure]
    e.getMessage shouldBe "decimal precision exceeds 18"
  }

  "SQL multiplying two decimal(18,10) columns" should "still refuse with the same message" in {
    val e = refused("select a * b from t")
    e.getMessage shouldBe "Mul(0,1) does not apply to [Decimal(18,10),Decimal(18,10),Utf8]"
  }

  "casting a too-large text value to decimal(18,2)" should "raise a typed user failure" in {
    val e = refused("select cast(s as decimal(18, 2)) from t limit 1")
    e.getClass shouldBe classOf[ScarletUserFailure]
    e.getMessage shouldBe "99999999999999999.99 does not fit decimal(18, 2)"
  }

  "WideDecimal.castFrom over an out-of-range Int64" should "raise a typed user failure" in {
    val longs = Int64Column.of(Array(1_000_000_000_000_000_001L), Validity.allValid(1), 1)
    val e =
      try
        WideDecimal.castFrom(longs, 18, 0, 1)
        fail("expected a typed user failure")
      catch case e: IllegalArgumentException => e
    e.getClass shouldBe classOf[ScarletUserFailure]
    e.getMessage shouldBe "decimal value does not fit precision 18"
  }

  "WideDecimal.castFrom over a non-numeric text" should "raise a typed user failure" in {
    val texts = DictUtf8Column.fromNullable(Seq(Some("abc")))
    val e =
      try
        WideDecimal.castFrom(texts, 18, 2, 1)
        fail("expected a typed user failure")
      catch case e: IllegalArgumentException => e
    e.getClass shouldBe classOf[ScarletUserFailure]
    e.getMessage shouldBe "abc is not a number"
  }
