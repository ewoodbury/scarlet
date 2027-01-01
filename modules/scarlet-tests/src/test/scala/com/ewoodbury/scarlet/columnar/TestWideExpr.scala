package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{
  ColumnExpr,
  ColumnLiteral,
  CompareOp,
  WideColumns,
  WideInput,
}
import com.ewoodbury.scarlet.support.Check

/** Batch evaluation of one wide expression against expected cells. */
class TestWideExpr extends AnyFlatSpec with Matchers:

  "a wide expression" should "multiply longs and keep a null factor null" in {
    val rows = computed(
      WideColumns(
        Vector(
          WideInput.nullableLongs("price", Array(10L, 0L, 4L), Array(true, false, true)),
          WideInput.longs("discount", Array(2L, 3L, 5L)),
        ),
      ),
      ColumnExpr.Mul(0, 1),
      "revenue",
    )
    rows.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Int64(20L),
      Cell.Null,
      Cell.Int64(20L),
    )
  }

  it should "add an int and a long as a long" in {
    val rows = computed(
      WideColumns(
        Vector(
          WideInput.ints("n", Array(Int.MaxValue)),
          WideInput.longs("k", Array(1L)),
        ),
      ),
      ColumnExpr.Add(0, 1),
      "sum",
    )
    rows.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Int64(Int.MaxValue.toLong + 1L))
  }

  it should "add a long and a float as a float" in {
    val rows = computed(
      WideColumns(
        Vector(
          WideInput.longs("k", Array(1L)),
          WideInput.floats("f", Array(0.5f)),
        ),
      ),
      ColumnExpr.Add(0, 1),
      "sum",
    )
    Check.last(Check.first(rows).fields).kind shouldBe ColumnKind.Float32
    rows.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Float32(1.5f))
  }

  it should "compare an int with a long" in {
    val rows = computed(
      WideColumns(
        Vector(
          WideInput.nullableInts("n", Array(1, 0, 4), Array(true, false, true)),
          WideInput.longs("k", Array(1L, 2L, 3L)),
        ),
      ),
      ColumnExpr.Compare(CompareOp.Gt, 0, 1),
      "keep",
    )
    rows.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Bool(false),
      Cell.Null,
      Cell.Bool(true),
    )
  }

  it should "use sql three-valued and, or, and not" in {
    val table = WideColumns(
      Vector(
        WideInput.nullableBools("a", Array(true, false, true), Array(true, true, false)),
        WideInput.bools("b", Array(false, true, true)),
      ),
    )
    computed(table, ColumnExpr.Or(0, 1), "or").map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Bool(true),
      Cell.Bool(true),
      Cell.Bool(true),
    )
    computed(table, ColumnExpr.And(0, 1), "and").map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Bool(false),
      Cell.Bool(false),
      Cell.Null,
    )
    computed(table, ColumnExpr.Not(0), "not").map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Bool(false),
      Cell.Bool(true),
      Cell.Null,
    )
  }

  it should "cast with the same conversions" in {
    val table = WideColumns(
      Vector(
        WideInput.longs("k", Array(5L)),
        WideInput.doubles("x", Array(1.9)),
      ),
    )
    computed(table, ColumnExpr.Cast(0, ColumnKind.Int32), "n")
      .map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Int32(5),
    )
    computed(table, ColumnExpr.Cast(1, ColumnKind.Int32), "n")
      .map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Int32(2),
    )
  }

  it should "append a literal" in {
    val base = WideColumns(Vector(WideInput.ints("n", Array(1))))
    computed(base, ColumnExpr.Lit(ColumnLiteral.Int32(11)), "k")
      .map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Int32(11),
    )
    computed(base, ColumnExpr.Lit(ColumnLiteral.Int64(11L)), "k")
      .map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Int64(11L),
    )
    computed(base, ColumnExpr.Lit(ColumnLiteral.Float64(1.5)), "k")
      .map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Float64(1.5),
    )
    computed(base, ColumnExpr.Lit(ColumnLiteral.Bool(false)), "k")
      .map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Bool(false),
    )
  }

  it should "add a literal to an int" in {
    val base = WideColumns(Vector(WideInput.ints("n", Array(1, 2))))
    val lit = ColumnExpr.Lit(ColumnLiteral.Int32(11))
    val (fields, batch) = WideExpr.append(WideBatch.encode(base), base.fields, lit, "eleven")
    WideBatch.decode(batch, fields).map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Int32(11),
      Cell.Int32(11),
    )
    val (sumFields, sumBatch) = WideExpr.append(batch, fields, ColumnExpr.Add(0, 1), "sum")
    WideBatch.decode(sumBatch, sumFields).map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Int32(12),
      Cell.Int32(13),
    )
  }

  it should "divide integers toward zero" in {
    val rows = computed(
      WideColumns(
        Vector(
          WideInput.ints("n", Array(-5, 5, 7)),
          WideInput.ints("d", Array(2, -2, 2)),
        ),
      ),
      ColumnExpr.Div(0, 1),
      "q",
    )
    rows.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Int32(-2),
      Cell.Int32(-2),
      Cell.Int32(3),
    )
    val longs = computed(
      WideColumns(
        Vector(
          WideInput.longs("n", Array(-5L)),
          WideInput.longs("d", Array(2L)),
        ),
      ),
      ColumnExpr.Div(0, 1),
      "q",
    )
    longs.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Int64(-2L))
  }

  it should "leave a null divisor null" in {
    val rows = computed(
      WideColumns(
        Vector(
          WideInput.ints("n", Array(5, 5)),
          WideInput.nullableInts("d", Array(0, 2), Array(false, true)),
        ),
      ),
      ColumnExpr.Div(0, 1),
      "q",
    )
    rows.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Null, Cell.Int32(2))
  }

  it should "divide a double" in {
    val rows = computed(
      WideColumns(
        Vector(
          WideInput.doubles("n", Array(1.5)),
          WideInput.doubles("d", Array(0.5)),
        ),
      ),
      ColumnExpr.Div(0, 1),
      "q",
    )
    Check.last(Check.first(rows).fields).kind shouldBe ColumnKind.Float64
    rows.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Float64(3.0))
  }

  it should "refuse a present zero divisor" in {
    val table = WideColumns(
      Vector(
        WideInput.ints("n", Array(8, 5)),
        WideInput.ints("d", Array(2, 0)),
      ),
    )
    val thrown = the[IllegalArgumentException] thrownBy {
      WideExpr.append(WideBatch.encode(table), table.fields, ColumnExpr.Div(0, 1), "q")
    }
    thrown.getMessage shouldBe "divide by zero"
    val negativeZero = WideColumns(
      Vector(
        WideInput.doubles("n", Array(1.0)),
        WideInput.doubles("d", Array(-0.0)),
      ),
    )
    // A float follows IEEE 754 and does not fail.
    val (quotFields, quotBatch) = WideExpr.append(
      WideBatch.encode(negativeZero),
      negativeZero.fields,
      ColumnExpr.Div(0, 1),
      "q",
    )
    WideBatch.decode(quotBatch, quotFields).map(row => Check.last(row.cells)) shouldBe
      Vector(Cell.Float64(Double.NegativeInfinity))
  }

  it should "keep a null condition null and ignore the other arm" in {
    val rows = computed(
      WideColumns(
        Vector(
          WideInput.nullableBools(
            "c",
            Array(true, false, false, true, false),
            Array(true, true, false, true, true),
          ),
          WideInput.nullableInts(
            "t",
            Array(1, 1, 1, 0, 0),
            Array(true, true, true, false, false),
          ),
          WideInput.nullableInts(
            "e",
            Array(0, 0, 4, 4, 4),
            Array(false, false, true, true, true),
          ),
        ),
      ),
      ColumnExpr.Case(0, Some(1), Some(2)),
      "arm",
    )
    rows.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Int32(1),
      Cell.Null,
      Cell.Null,
      Cell.Null,
      Cell.Int32(4),
    )
  }

  it should "refuse an int arm beside a long arm" in {
    val table = WideColumns(
      Vector(
        WideInput.bools("c", Array(true)),
        WideInput.ints("a", Array(1)),
        WideInput.longs("b", Array(1L)),
      ),
    )
    val expr = ColumnExpr.Case(0, Some(1), Some(2))
    val thrown = the[IllegalArgumentException] thrownBy {
      WideExpr.append(WideBatch.encode(table), table.fields, expr, "x")
    }
    thrown.getMessage should include("Case")
  }

  it should "reject a string factor" in {
    val table = WideColumns(
      Vector(
        WideInput.longs("k", Array(1L)),
        WideInput.strings("s", Array("a")),
      ),
    )
    an[IllegalArgumentException] should be thrownBy {
      WideExpr.append(WideBatch.encode(table), table.fields, ColumnExpr.Mul(0, 1), "bad")
    }
  }

  it should "compare dictionary strings against a literal with nulls and LIKE" in {
    val table = WideColumns(
      Vector(
        WideInput.nullableStrings(
          "s",
          Array("alpha", "beta", "", "alphabet", "gamma"),
          Array(true, true, false, true, true),
        ),
      ),
    )
    val (litFields, withLit) =
      WideExpr.append(
        WideBatch.encode(table),
        table.fields,
        ColumnExpr.Lit(ColumnLiteral.Utf8("alpha")),
        "lit",
      )
    def flags(op: CompareOp): Vector[Cell] =
      val (fields, batch) =
        WideExpr.append(withLit, litFields, ColumnExpr.Compare(op, 0, 1), "flag")
      WideBatch.decode(batch, fields).map(row => Check.last(row.cells))
    flags(CompareOp.Eq) shouldBe Vector(
      Cell.Bool(true),
      Cell.Bool(false),
      Cell.Null,
      Cell.Bool(false),
      Cell.Bool(false),
    )
    flags(CompareOp.Ne) shouldBe Vector(
      Cell.Bool(false),
      Cell.Bool(true),
      Cell.Null,
      Cell.Bool(true),
      Cell.Bool(true),
    )
    flags(CompareOp.Lt) shouldBe Vector(
      Cell.Bool(false),
      Cell.Bool(false),
      Cell.Null,
      Cell.Bool(false),
      Cell.Bool(false),
    )
    flags(CompareOp.Like) shouldBe Vector(
      Cell.Bool(true),
      Cell.Bool(false),
      Cell.Null,
      Cell.Bool(false),
      Cell.Bool(false),
    )
    flags(CompareOp.Unlike) shouldBe Vector(
      Cell.Bool(false),
      Cell.Bool(true),
      Cell.Null,
      Cell.Bool(true),
      Cell.Bool(true),
    )
  }

  it should "compare larger dictionaries without a match table" in {
    val leftValues = Array.tabulate(80)(index => s"left-${index % 70}")
    val rightValues = Array.tabulate(80)(index => s"right-${(index + 7) % 70}")
    val table = WideColumns(
      Vector(
        WideInput.strings("a", leftValues),
        WideInput.strings("b", rightValues),
      ),
    )
    val (fields, batch) =
      WideExpr.append(
        WideBatch.encode(table),
        table.fields,
        ColumnExpr.Compare(CompareOp.Eq, 0, 1),
        "eq",
      )
    val decoded = WideBatch.decode(batch, fields).map(row => Check.last(row.cells))
    decoded.length shouldBe 80
    decoded.foreach(cell => cell shouldBe Cell.Bool(false))
    val (likeFields, likeBatch) =
      WideExpr.append(
        WideBatch.encode(table),
        table.fields,
        ColumnExpr.Compare(CompareOp.Like, 0, 1),
        "like",
      )
    val liked = WideBatch.decode(likeBatch, likeFields).map(row => Check.last(row.cells))
    liked.length shouldBe 80
    liked.foreach(cell => cell shouldBe Cell.Bool(false))
  }

  it should "compare dates and timestamps with and without nulls" in {
    val dates = computed(
      WideColumns(
        Vector(
          WideInput.nullableDates("a", Array(1, 2, 3, 4), Array(true, false, true, true)),
          WideInput.dates("b", Array(2, 2, 2, 2)),
        ),
      ),
      ColumnExpr.Compare(CompareOp.Lt, 0, 1),
      "lt",
    )
    dates.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Bool(true),
      Cell.Null,
      Cell.Bool(false),
      Cell.Bool(false),
    )
    val equal = computed(
      WideColumns(
        Vector(
          WideInput.dates("a", Array(1, 2, 2, 4)),
          WideInput.dates("b", Array(2, 2, 3, 3)),
        ),
      ),
      ColumnExpr.Compare(CompareOp.Eq, 0, 1),
      "eq",
    )
    equal.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Bool(false),
      Cell.Bool(true),
      Cell.Bool(false),
      Cell.Bool(false),
    )
    val stamps = computed(
      WideColumns(
        Vector(
          WideInput.nullableTimestamps("a", Array(1L, 2L, 3L), Array(true, false, true)),
          WideInput.timestamps("b", Array(3L, 2L, 1L)),
        ),
      ),
      ColumnExpr.Compare(CompareOp.Ge, 0, 1),
      "ge",
    )
    stamps.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Bool(false),
      Cell.Null,
      Cell.Bool(true),
    )
    val allStamps = computed(
      WideColumns(
        Vector(
          WideInput.timestamps("a", Array(1L, 2L, 3L)),
          WideInput.timestamps("b", Array(3L, 2L, 1L)),
        ),
      ),
      ColumnExpr.Compare(CompareOp.Ne, 0, 1),
      "ne",
    )
    allStamps.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Bool(true),
      Cell.Bool(false),
      Cell.Bool(true),
    )
  }

  private def computed(table: WideColumns, expr: ColumnExpr, name: String): Vector[Row] =
    val (fields, batch) = WideExpr.append(WideBatch.encode(table), table.fields, expr, name)
    val rows = WideBatch.decode(batch, fields)
    val kind = Check.last(Check.first(rows).fields).kind
    rows.foreach(row => Check.last(row.fields) shouldBe ColumnField(name, kind))
    rows
