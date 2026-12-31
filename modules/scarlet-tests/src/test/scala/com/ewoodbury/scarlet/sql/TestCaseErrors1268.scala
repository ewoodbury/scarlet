package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.{ColumnKind, ScarletUnsupportedFailure}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * `WideCase` unsupported-kind throws are typed. The SQL binder refuses mismatched CASE arms first,
 * so the `WideCase` sites are exercised directly here.
 */
class TestCaseErrors1268 extends AnyFlatSpec with Matchers:

  ExecutionModuleSupport.initialize()

  private val flags: BoolColumn = BoolColumn.of(Array(1.toByte, 0.toByte), Validity.allValid(2), 2)
  private val ints: Int32Column = Int32Column.of(Array(1, 2), Validity.allValid(2), 2)
  private val texts: DictUtf8Column = DictUtf8Column.fromNullable(Seq(Some("ab"), Some("cde")))

  private def batchOf(
      cols: IndexedSeq[com.ewoodbury.scarlet.columnar.internal.Column],
  ): ColumnBatch =
    new ColumnBatch(cols.map(_.logicalType), cols, 2)

  private def typed(thunk: => Any): Throwable =
    try
      thunk
      fail("expected a typed unsupported failure")
    catch case e: IllegalArgumentException => e

  "WideCase over a Time kind" should "raise a typed unsupported failure" in {
    val e =
      typed(WideCase.column(batchOf(Vector(flags, ints)), 0, Some(1), None, ColumnKind.Time, 2))
    e.getClass shouldBe classOf[ScarletUnsupportedFailure]
    e.getMessage shouldBe "Time is not supported"
  }

  "WideCase with an int kind over a text arm" should "raise a typed unsupported failure" in {
    val e =
      typed(WideCase.column(batchOf(Vector(flags, texts)), 0, Some(1), None, ColumnKind.Int32, 2))
    e.getClass shouldBe classOf[ScarletUnsupportedFailure]
    e.getMessage shouldBe "expected an int, found Utf8Dict"
  }

  "WideCase with a date kind over an int arm" should "raise a typed unsupported failure" in {
    val e =
      typed(WideCase.column(batchOf(Vector(flags, ints)), 0, Some(1), None, ColumnKind.Date, 2))
    e.getClass shouldBe classOf[ScarletUnsupportedFailure]
    e.getMessage shouldBe "expected a date, found Int32"
  }

  "WideCase with a non-bool condition" should "raise a typed unsupported failure" in {
    val e =
      typed(WideCase.column(batchOf(Vector(ints, ints)), 0, Some(1), None, ColumnKind.Int32, 2))
    e.getClass shouldBe classOf[ScarletUnsupportedFailure]
    e.getMessage shouldBe "expected a bool, found Int32"
  }

  "WideCase with a decimal arm of another precision and scale" should "raise a typed unsupported failure" in {
    val dec = DecimalColumn.of(18, 4, Array(15000000000L, 25000000000L), Validity.allValid(2), 2)
    val e = typed(
      WideCase.column(batchOf(Vector(flags, dec)), 0, Some(1), None, ColumnKind.Decimal(18, 2), 2),
    )
    e.getClass shouldBe classOf[ScarletUnsupportedFailure]
    e.getMessage shouldBe "expected decimal(18, 2), found Decimal(18,4)"
  }
