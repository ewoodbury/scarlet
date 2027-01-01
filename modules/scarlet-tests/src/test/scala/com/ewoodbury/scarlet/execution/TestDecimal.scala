package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{WideBatch, WideExpr}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.support.Check

/**
 * Decimal columns are scaled longs. Add, multiply, divide, a literal compare, an ungrouped sum, an
 * ungrouped or grouped min and max, a distinct count, and a decimal group key match a row fold. A
 * 19th digit refuses. A null input stays null.
 */
class TestDecimal extends AnyFlatSpec with Matchers with ColumnarExecLifecycle:

  private val rows = 4096

  "decimal arithmetic" should "add different scales and keep a null" in {
    val table = WideColumns(
      Vector(
        WideInput.nullableDecimals("a", 4, 2, Array(150L, 0L), Array(true, true)),
        WideInput.nullableDecimals("b", 4, 3, Array(125L, 0L), Array(true, false)),
      ),
    )
    val summed = computed(table, ColumnExpr.Add(0, 1), "sum")
    Check.last(Check.first(summed).fields).kind shouldBe ColumnKind.Decimal(6, 3)
    summed.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Decimal(6, 3, 1625L), Cell.Null)
  }

  it should "subtract after aligning scales" in {
    val table = WideColumns(
      Vector(
        WideInput.decimals("a", 4, 2, Array(500L)),
        WideInput.decimals("b", 4, 3, Array(1250L)),
      ),
    )
    val difference = computed(table, ColumnExpr.Sub(0, 1), "diff")
    Check.last(Check.first(difference).fields).kind shouldBe ColumnKind.Decimal(6, 3)
    difference.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Decimal(6, 3, 3750L))
  }

  it should "multiply and widen precision and scale" in {
    val table = WideColumns(
      Vector(
        WideInput.decimals("a", 2, 1, Array(15L)),
        WideInput.decimals("b", 2, 1, Array(25L)),
      ),
    )
    val product = computed(table, ColumnExpr.Mul(0, 1), "product")
    Check.last(Check.first(product).fields).kind shouldBe ColumnKind.Decimal(4, 2)
    product.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Decimal(4, 2, 375L))
  }

  it should "compare a column with a literal after aligning scales" in {
    val table = WideColumns(
      Vector(
        WideInput.decimals("a", 3, 2, Array(150L, 160L)),
        WideInput.decimals("mark", 2, 1, Array(15L, 15L)),
      ),
    )
    val compared = computed(table, ColumnExpr.Compare(CompareOp.Eq, 0, 1), "eq")
    compared.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Bool(true), Cell.Bool(false))
  }

  it should "compare equal-scale decimal columns directly and keep nulls" in {
    val count = 130
    val left = Array.tabulate(count)(row => (row % 7 - 3).toLong)
    val right = Array.tabulate(count)(row => ((row + 2) % 7 - 3).toLong)
    val leftPresent = Array.tabulate(count)(row => row % 11 != 0)
    val rightPresent = Array.tabulate(count)(row => row % 13 != 0)
    val table = WideColumns(
      Vector(
        WideInput.nullableDecimals("a", 4, 2, left, leftPresent),
        WideInput.nullableDecimals("b", 4, 2, right, rightPresent),
      ),
    )
    val less = computed(table, ColumnExpr.Compare(CompareOp.Lt, 0, 1), "lt")
    less.map(row => Check.last(row.cells)) shouldBe Vector.tabulate(count) { row =>
      if leftPresent(row) && rightPresent(row) then Cell.Bool(left(row) < right(row))
      else Cell.Null
    }
    val equal = computed(table, ColumnExpr.Compare(CompareOp.Eq, 0, 1), "eq")
    equal.map(row => Check.last(row.cells)) shouldBe Vector.tabulate(count) { row =>
      if leftPresent(row) && rightPresent(row) then Cell.Bool(left(row) == right(row))
      else Cell.Null
    }
    val whole = WideColumns(
      Vector(
        WideInput.decimals("a", 4, 2, left),
        WideInput.decimals("b", 4, 2, right),
      ),
    )
    val ge = computed(whole, ColumnExpr.Compare(CompareOp.Ge, 0, 1), "ge")
    ge.map(row => Check.last(row.cells)) shouldBe Vector.tabulate(count)(row =>
      Cell.Bool(left(row) >= right(row)),
    )
  }

  it should "cast a decimal to a long, rounding half away from zero" in {
    val ints = WideColumns(Vector(WideInput.ints("n", Array(5, -1))))
    val widened = computed(ints, ColumnExpr.Cast(0, ColumnKind.Decimal(4, 2)), "money")
    widened.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Decimal(4, 2, 500L),
      Cell.Decimal(4, 2, -100L),
    )
    val money = WideColumns(Vector(WideInput.decimals("m", 4, 2, Array(150L, -150L, -99L))))
    val narrowed = computed(money, ColumnExpr.Cast(0, ColumnKind.Int64), "whole")
    narrowed
      .map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Int64(2L),
      Cell.Int64(-2L),
      Cell.Int64(-1L),
    )
  }

  it should "match a row fold on a few thousand rows" in {
    val left = Array.tabulate(rows)(row => (row % 1000).toLong)
    val right = Array.tabulate(rows)(row => (row % 50).toLong)
    val present = Array.tabulate(rows)(row => row != 7)
    val table = WideColumns(
      Vector(
        WideInput.nullableDecimals("a", 4, 0, left, present),
        WideInput.decimals("b", 2, 0, right),
      ),
    )
    val summed = computed(table, ColumnExpr.Add(0, 1), "sum")
    Check.last(Check.first(summed).fields).kind shouldBe ColumnKind.Decimal(5, 0)
    val expected = Vector.tabulate(rows) { row =>
      if (present(row)) then Cell.Decimal(5, 0, left(row) + right(row)) else Cell.Null
    }
    summed.map(row => Check.last(row.cells)) shouldBe expected
    val product = computed(table, ColumnExpr.Mul(0, 1), "product")
    Check.last(Check.first(product).fields).kind shouldBe ColumnKind.Decimal(6, 0)
    product.map(row => Check.last(row.cells)) shouldBe Vector.tabulate(rows) { row =>
      if (present(row)) then Cell.Decimal(6, 0, left(row) * right(row)) else Cell.Null
    }
  }

  it should "keep a decimal payload through an int join" in {
    val left = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2)),
        WideInput.decimals("m", 4, 2, Array(150L, 250L)),
      ),
      2,
    )
    val right = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(2, 1)),
        WideInput.ints("q", Array(7, 8)),
      ),
      2,
    )
    val joined = collect(left.hashJoinColumns(right, 0, 0))
    joined.map(_.cells).sortBy {
      case Vector(Cell.Int32(key), _, _) => key
      case other => throw new IllegalArgumentException(s"joined row $other")
    } shouldBe List(
      Vector(Cell.Int32(1), Cell.Decimal(4, 2, 150L), Cell.Int32(8)),
      Vector(Cell.Int32(2), Cell.Decimal(4, 2, 250L), Cell.Int32(7)),
    )
  }

  it should "filter a decimal column against a literal" in {
    val input = WideInput.nullableDecimals(
      "m",
      4,
      2,
      Array(150L, 0L, 250L),
      Array(true, false, true),
    )
    val planned = DatasetPlans
      .ofColumns(Vector(input), 1)
      .filterColumn(0, ColumnCompare(CompareOp.Gt, ColumnLiteral.Decimal(4, 2, 200L)))
    val kept = collect(planned)
    kept.map(row => Check.first(row.cells)) shouldBe List(Cell.Decimal(4, 2, 250L))
  }

  "an ungrouped decimal min" should "skip nulls" in {
    val values = Array.tabulate(rows)(row => (row % 1000).toLong - 20L)
    val present = Array.tabulate(rows)(row => row != 7)
    val (least, most) = extremes(values, present)
    val planned = DatasetPlans.ofColumns(
      Vector(WideInput.nullableDecimals("a", 4, 0, values, present)),
      4,
    )
    val grouped = planned.groupColumns(Vector.empty[Int], Vector(Measure.Min(0), Measure.Max(0)))
    collect(grouped).map(_.cells) shouldBe List(
      Vector(Cell.Int64(rows.toLong), Cell.Decimal(4, 0, least), Cell.Decimal(4, 0, most)),
    )
  }

  it should "return null from a global group of an empty column" in {
    val planned = DatasetPlans.ofColumns(
      Vector(WideInput.decimals("a", 4, 2, Array.emptyLongArray)),
      1,
    )
    val grouped = planned.groupColumns(Vector.empty[Int], Vector(Measure.Min(0), Measure.Max(0)))
    collect(grouped).map(_.cells) shouldBe List(Vector(Cell.Int64(0L), Cell.Null, Cell.Null))
  }

  "a grouped decimal min" should "skip nulls and stay null when a group saw nothing" in {
    val planned = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 1, 2, 3)),
        WideInput.nullableDecimals(
          "price",
          4,
          2,
          Array(150L, 50L, 0L, -25L),
          Array(true, true, false, true),
        ),
      ),
      2,
    )
    val grouped = planned.groupColumns(Vector(0), Vector(Measure.Min(1), Measure.Max(1)))
    collect(grouped).map(_.cells) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(2L), Cell.Decimal(4, 2, 50L), Cell.Decimal(4, 2, 150L)),
      Vector(Cell.Int32(2), Cell.Int64(1L), Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Int64(1L), Cell.Decimal(4, 2, -25L), Cell.Decimal(4, 2, -25L)),
    )
  }

  "decimal equality" should "hash equal values at different scales as one key" in {
    DecimalRules.compare(120L, 2, 12L, 1) shouldBe 0
    DecimalRules.canonical(120L, 2) shouldBe DecimalRules.canonical(12L, 1)
    DecimalRules.hash(120L, 2) shouldBe DecimalRules.hash(12L, 1)
    DecimalRules.hash(12L, 0) should not be DecimalRules.hash(12L, 1)
    DecimalRules.keyCell(120L, 2) shouldBe DecimalRules.keyCell(12L, 1)
    DecimalRules.canonical(0L, 4) shouldBe (0L, 0)
  }

  "a decimal distinct" should "skip nulls and count equal unscaled values once" in {
    val planned = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableDecimals(
          "price",
          4,
          2,
          Array(150L, 150L, 0L, 50L),
          Array(true, true, false, true),
        ),
      ),
      2,
    )
    val grouped = planned.groupColumns(Vector.empty[Int], Vector(Measure.Distinct(0)))
    collect(grouped).map(_.cells) shouldBe List(Vector(Cell.Int64(4L), Cell.Int64(2L)))
  }

  "a decimal group key" should "keep a null and sum each present price" in {
    val planned = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableDecimals(
          "price",
          4,
          2,
          Array(150L, 50L, 150L, 0L),
          Array(true, true, true, false),
        ),
        WideInput.ints("qty", Array(1, 2, 3, 4)),
      ),
      2,
    )
    val grouped = planned.groupColumns(Vector(0), Vector(Measure.Sum(1)))
    collect(grouped).map(_.cells).sortBy {
      case Vector(Cell.Decimal(_, _, value), _, _) => value
      case Vector(Cell.Null, _, _) => Long.MinValue
      case other => throw new IllegalArgumentException(s"grouped row $other")
    } shouldBe List(
      Vector(Cell.Null, Cell.Int64(1L), Cell.Int64(4L)),
      Vector(Cell.Decimal(4, 2, 50L), Cell.Int64(1L), Cell.Int64(2L)),
      Vector(Cell.Decimal(4, 2, 150L), Cell.Int64(2L), Cell.Int64(4L)),
    )
  }

  "a decimal join key" should "match equal unscaled values and skip a null key" in {
    val left = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableDecimals(
          "price",
          4,
          2,
          Array(150L, 50L, 0L, 150L),
          Array(true, true, false, true),
        ),
        WideInput.ints("id", Array(1, 2, 3, 4)),
      ),
      2,
    )
    val right = DatasetPlans.ofColumns(
      Vector(
        WideInput.decimals("price", 4, 2, Array(50L, 150L)),
        WideInput.ints("qty", Array(8, 9)),
      ),
      2,
    )
    collect(left.hashJoinColumns(right, 0, 0)).map(_.cells).sortBy {
      case Vector(_, Cell.Int32(id), _) => id
      case other => throw new IllegalArgumentException(s"joined row $other")
    } shouldBe List(
      Vector(Cell.Decimal(4, 2, 150L), Cell.Int32(1), Cell.Int32(9)),
      Vector(Cell.Decimal(4, 2, 50L), Cell.Int32(2), Cell.Int32(8)),
      Vector(Cell.Decimal(4, 2, 150L), Cell.Int32(4), Cell.Int32(9)),
    )
  }

  it should "match equal values at different scales" in {
    val left = DatasetPlans.ofColumns(
      Vector(
        WideInput.decimals("price", 4, 2, Array(120L)),
        WideInput.ints("id", Array(1)),
      ),
      1,
    )
    val right = DatasetPlans.ofColumns(
      Vector(
        WideInput.decimals("price", 3, 1, Array(12L)),
        WideInput.ints("qty", Array(7)),
      ),
      1,
    )
    collect(left.hashJoinColumns(right, 0, 0)).map(_.cells) shouldBe List(
      Vector(Cell.Decimal(4, 2, 120L), Cell.Int32(1), Cell.Int32(7)),
    )
  }

  it should "keep a present left key with no partner on a left outer join" in {
    val left = DatasetPlans.ofColumns(
      Vector(
        WideInput.decimals("price", 4, 2, Array(150L, 50L)),
        WideInput.ints("id", Array(1, 2)),
      ),
      2,
    )
    val right = DatasetPlans.ofColumns(
      Vector(
        WideInput.decimals("price", 4, 2, Array(50L)),
        WideInput.ints("qty", Array(8)),
      ),
      1,
    )
    collect(left.leftJoinColumns(right, 0, 0)).map(_.cells).sortBy {
      case Vector(_, Cell.Int32(id), _) => id
      case other => throw new IllegalArgumentException(s"joined row $other")
    } shouldBe List(
      Vector(Cell.Decimal(4, 2, 150L), Cell.Int32(1), Cell.Null),
      Vector(Cell.Decimal(4, 2, 50L), Cell.Int32(2), Cell.Int32(8)),
    )
  }

  "a decimal that does not fit" should "refuse a 19th digit and a result past 18" in {
    val stored = the[IllegalArgumentException] thrownBy {
      WideInput.decimals("a", 18, 0, Array(DecimalRules.pow10(18)))
    }
    stored.getMessage shouldBe "decimal value does not fit precision 18"
    val kind = the[IllegalArgumentException] thrownBy {
      DecimalRules.add(1L, 18, 0, 1L, 18, 0)
    }
    kind.getMessage shouldBe "decimal precision exceeds 18"
    // An expression whose operands declare 18 digits each is allowed: the capped kind applies
    // and a sum that fits 18 digits stores. Only a sum past 18 digits refuses, at store time.
    val fitting = WideColumns(
      Vector(
        WideInput.decimals("a", 18, 0, Array(1L)),
        WideInput.decimals("b", 18, 0, Array(1L)),
      ),
    )
    val (appendedFields, appended) =
      WideExpr.append(WideBatch.encode(fitting), fitting.fields, ColumnExpr.Add(0, 1), "sum")
    WideBatch.decode(appended, appendedFields).map(_.cells) shouldBe List(
      Vector(Cell.Decimal(18, 0, 1L), Cell.Decimal(18, 0, 1L), Cell.Decimal(18, 0, 2L)),
    )
    val overflowing = WideColumns(
      Vector(
        WideInput.decimals("a", 18, 0, Array(DecimalRules.pow10(18) - 1L)),
        WideInput.decimals("b", 18, 0, Array(1L)),
      ),
    )
    val thrown = the[IllegalArgumentException] thrownBy {
      WideExpr.append(
        WideBatch.encode(overflowing),
        overflowing.fields,
        ColumnExpr.Add(0, 1),
        "sum",
      )
    }
    thrown.getMessage shouldBe "decimal value does not fit precision 18"
  }

  it should "store a product whose precisions sum past 18" in {
    val table = WideColumns(
      Vector(
        WideInput.decimals("a", 15, 2, Array(100L)),
        WideInput.decimals("b", 12, 2, Array(100L)),
      ),
    )
    val product = computed(table, ColumnExpr.Mul(0, 1), "product")
    Check.last(Check.first(product).fields).kind shouldBe ColumnKind.Decimal(18, 4)
    product.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Decimal(18, 4, 10000L))
    val negative = WideColumns(
      Vector(
        WideInput.decimals("a", 2, 1, Array(-15L)),
        WideInput.decimals("b", 2, 1, Array(25L)),
      ),
    )
    val signed = computed(negative, ColumnExpr.Mul(0, 1), "product")
    signed.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Decimal(4, 2, -375L))
  }

  it should "refuse a product that needs a 19th digit" in {
    val table = WideColumns(
      Vector(
        WideInput.decimals("a", 15, 2, Array(1000000000000L)),
        WideInput.decimals("b", 12, 2, Array(100000000L)),
      ),
    )
    val thrown = the[IllegalArgumentException] thrownBy {
      WideExpr.append(WideBatch.encode(table), table.fields, ColumnExpr.Mul(0, 1), "product")
    }
    thrown.getMessage shouldBe "decimal value does not fit precision 18"
  }

  it should "refuse a scale sum past 18" in {
    val overflow = the[IllegalArgumentException] thrownBy {
      DecimalRules.multiply(1L, 18, 10, 1L, 18, 10)
    }
    overflow.getMessage shouldBe "decimal precision exceeds 18"
    val table = WideColumns(
      Vector(
        WideInput.decimals("a", 18, 10, Array(1L)),
        WideInput.decimals("b", 18, 10, Array(1L)),
      ),
    )
    val thrown = the[IllegalArgumentException] thrownBy {
      WideExpr.append(WideBatch.encode(table), table.fields, ColumnExpr.Mul(0, 1), "product")
    }
    thrown.getMessage should include("does not apply")
  }

  it should "promote an int beside a decimal and keep the value exact" in {
    val table = WideColumns(
      Vector(
        WideInput.decimals("a", 4, 2, Array(150L)),
        WideInput.ints("n", Array(2)),
      ),
    )
    val summed = computed(table, ColumnExpr.Add(0, 1), "sum")
    Check.last(Check.first(summed).fields).kind shouldBe ColumnKind.Decimal(13, 2)
    summed.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Decimal(13, 2, 350L))
    val widened = WideColumns(
      Vector(
        WideInput.decimals("a", 4, 2, Array(150L)),
        WideInput.longs("n", Array(3L)),
      ),
    )
    val product = computed(widened, ColumnExpr.Mul(0, 1), "product")
    Check.last(Check.first(product).fields).kind shouldBe ColumnKind.Decimal(18, 2)
    product.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Decimal(18, 2, 450L))
  }

  it should "refuse a long that does not fit beside a decimal" in {
    val table = WideColumns(
      Vector(
        WideInput.decimals("a", 4, 2, Array(150L)),
        WideInput.longs("n", Array(Long.MaxValue)),
      ),
    )
    val thrown = the[IllegalArgumentException] thrownBy {
      WideExpr.append(WideBatch.encode(table), table.fields, ColumnExpr.Mul(0, 1), "product")
    }
    thrown.getMessage shouldBe "decimal value does not fit precision 18"
  }

  it should "compare a decimal with an int exactly" in {
    val table = WideColumns(
      Vector(
        WideInput.decimals("a", 4, 2, Array(150L, 50L)),
        WideInput.ints("n", Array(1, 1)),
      ),
    )
    val compared = computed(table, ColumnExpr.Compare(CompareOp.Gt, 0, 1), "gt")
    compared.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Bool(true), Cell.Bool(false))
  }

  it should "widen a decimal beside a float to the closest double" in {
    val tenth = java.math.BigDecimal.valueOf(1L, 1).doubleValue()
    val casted = computed(
      WideColumns(Vector(WideInput.decimals("a", 1, 1, Array(1L)))),
      ColumnExpr.Cast(0, ColumnKind.Float64),
      "as_double",
    )
    casted.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Float64(tenth))
    val table = WideColumns(
      Vector(
        WideInput.decimals("a", 1, 1, Array(1L)),
        WideInput.doubles("b", Array(3.0)),
      ),
    )
    val product = computed(table, ColumnExpr.Mul(0, 1), "product")
    Check.last(Check.first(product).fields).kind shouldBe ColumnKind.Float64
    product.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Float64(tenth * 3.0))
    val narrow = WideColumns(
      Vector(
        WideInput.decimals("a", 1, 1, Array(1L)),
        WideInput.floats("b", Array(3.0f)),
      ),
    )
    val widened = computed(narrow, ColumnExpr.Mul(0, 1), "product")
    Check.last(Check.first(widened).fields).kind shouldBe ColumnKind.Float64
    widened.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Float64(tenth * 3.0))
  }

  it should "divide at a scale from 4 through 8 and round half away from zero" in {
    val exact = computed(
      WideColumns(
        Vector(
          WideInput.decimals("a", 4, 2, Array(100L, 0L)),
          WideInput.decimals("b", 4, 2, Array(400L, 400L)),
        ),
      ),
      ColumnExpr.Div(0, 1),
      "q",
    )
    Check.last(Check.first(exact).fields).kind shouldBe ColumnKind.Decimal(18, 4)
    exact.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Decimal(18, 4, 2500L),
      Cell.Decimal(18, 4, 0L),
    )
    val tie = computed(
      WideColumns(
        Vector(
          WideInput.decimals("a", 2, 0, Array(1L, -1L)),
          WideInput.decimals("b", 2, 0, Array(32L, 32L)),
        ),
      ),
      ColumnExpr.Div(0, 1),
      "q",
    )
    tie.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Decimal(18, 4, 313L),
      Cell.Decimal(18, 4, -313L),
    )
    val capped = computed(
      WideColumns(
        Vector(
          WideInput.decimals("a", 18, 10, Array(10000000000L)),
          WideInput.decimals("b", 1, 0, Array(6L)),
        ),
      ),
      ColumnExpr.Div(0, 1),
      "q",
    )
    Check.last(Check.first(capped).fields).kind shouldBe ColumnKind.Decimal(18, 8)
    capped.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Decimal(18, 8, 16666667L))
  }

  it should "keep a null dividend and refuse a present zero" in {
    val table = WideColumns(
      Vector(
        WideInput.nullableDecimals("a", 4, 2, Array(100L, 0L), Array(true, false)),
        WideInput.decimals("b", 4, 2, Array(400L, 400L)),
      ),
    )
    val quotient = computed(table, ColumnExpr.Div(0, 1), "q")
    quotient.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Decimal(18, 4, 2500L),
      Cell.Null,
    )
    val zero = WideColumns(
      Vector(
        WideInput.decimals("a", 4, 2, Array(100L)),
        WideInput.decimals("b", 4, 2, Array(0L)),
      ),
    )
    val thrown = the[IllegalArgumentException] thrownBy {
      WideExpr.append(WideBatch.encode(zero), zero.fields, ColumnExpr.Div(0, 1), "q")
    }
    thrown.getMessage shouldBe "divide by zero"
  }

  it should "promote an int divisor and widen a float divisor" in {
    val divided = computed(
      WideColumns(
        Vector(
          WideInput.decimals("a", 4, 2, Array(100L)),
          WideInput.ints("n", Array(4)),
        ),
      ),
      ColumnExpr.Div(0, 1),
      "q",
    )
    Check.last(Check.first(divided).fields).kind shouldBe ColumnKind.Decimal(18, 4)
    divided.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Decimal(18, 4, 2500L))
    val tenth = java.math.BigDecimal.valueOf(1L, 1).doubleValue()
    val wide = computed(
      WideColumns(
        Vector(
          WideInput.decimals("a", 1, 1, Array(1L)),
          WideInput.doubles("b", Array(4.0)),
        ),
      ),
      ColumnExpr.Div(0, 1),
      "q",
    )
    Check.last(Check.first(wide).fields).kind shouldBe ColumnKind.Float64
    wide.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Float64(tenth / 4.0))
    val narrow = computed(
      WideColumns(
        Vector(
          WideInput.decimals("a", 1, 1, Array(1L)),
          WideInput.floats("b", Array(4.0f)),
        ),
      ),
      ColumnExpr.Div(0, 1),
      "q",
    )
    Check.last(Check.first(narrow).fields).kind shouldBe ColumnKind.Float64
    narrow.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Float64(tenth / 4.0))
  }

  it should "refuse a quotient that needs a 19th digit" in {
    val table = WideColumns(
      Vector(
        WideInput.decimals("a", 15, 0, Array(100000000000000L)),
        WideInput.decimals("b", 1, 0, Array(1L)),
      ),
    )
    val thrown = the[IllegalArgumentException] thrownBy {
      WideExpr.append(WideBatch.encode(table), table.fields, ColumnExpr.Div(0, 1), "q")
    }
    thrown.getMessage shouldBe "decimal value does not fit precision 18"
    val tooWide = WideColumns(
      Vector(
        WideInput.decimals("a", 4, 2, Array(100L)),
        WideInput.longs("n", Array(Long.MaxValue)),
      ),
    )
    val longThrown = the[IllegalArgumentException] thrownBy {
      WideExpr.append(WideBatch.encode(tooWide), tooWide.fields, ColumnExpr.Div(0, 1), "q")
    }
    longThrown.getMessage shouldBe "decimal value does not fit precision 18"
  }

  it should "compare a decimal with int columns and keep nulls" in {
    val table = WideColumns(
      Vector(
        WideInput.nullableDecimals(
          "a",
          5,
          2,
          Array(150L, 0L, 250L, 100L),
          Array(true, false, true, true),
        ),
        WideInput.ints("n", Array(1, 2, 2, 1)),
        WideInput.nullableLongs(
          "l",
          Array(1L, 0L, 3L, 1L),
          Array(true, true, false, true),
        ),
      ),
    )
    val ints = computed(table, ColumnExpr.Compare(CompareOp.Gt, 0, 1), "gt_int")
    ints.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Bool(true),
      Cell.Null,
      Cell.Bool(true),
      Cell.Bool(false),
    )
    val longs = computed(table, ColumnExpr.Compare(CompareOp.Ge, 0, 2), "ge_long")
    longs.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Bool(true),
      Cell.Null,
      Cell.Null,
      Cell.Bool(true),
    )
  }

  it should "cast int and long columns to decimal and refuse a 19th digit" in {
    val table = WideColumns(
      Vector(
        WideInput.nullableInts("n", Array(5, 0, -2), Array(true, false, true)),
        WideInput.nullableLongs(
          "l",
          Array(7L, 0L, -3L),
          Array(true, true, true),
        ),
      ),
    )
    val ints = computed(table, ColumnExpr.Cast(0, ColumnKind.Decimal(10, 0)), "d")
    ints.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Decimal(10, 0, 5L),
      Cell.Null,
      Cell.Decimal(10, 0, -2L),
    )
    val longs = computed(table, ColumnExpr.Cast(1, ColumnKind.Decimal(18, 0)), "d")
    longs.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Decimal(18, 0, 7L),
      Cell.Decimal(18, 0, 0L),
      Cell.Decimal(18, 0, -3L),
    )
    val huge = WideColumns(
      Vector(
        WideInput.decimals("a", 18, 0, Array(1L)),
        WideInput.longs("l", Array(1_000_000_000_000_000_000L)),
      ),
    )
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = computed(huge, ColumnExpr.Compare(CompareOp.Eq, 0, 1), "eq")
    }
    thrown.getMessage should include("decimal value does not fit precision 18")
  }

  private def computed(table: WideColumns, expr: ColumnExpr, name: String): Vector[Row] =
    val (fields, batch) = WideExpr.append(WideBatch.encode(table), table.fields, expr, name)
    WideBatch.decode(batch, fields)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def extremes(values: Array[Long], present: Array[Boolean]): (Long, Long) =
    var least = 0L
    var most = 0L
    var seen = false
    var row = 0
    while row < values.length do
      if present(row) then
        val value = values(row)
        if !seen || value < least then least = value
        if !seen || value > most then most = value
        seen = true
      row += 1
    if !seen then throw new IllegalArgumentException("expected a present decimal")
    (least, most)

  private def collect(planned: Dataset[Row]): List[Row] =
    val columnar = planned.collect().toList
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    val folded = planned.collect().toList
    columnar shouldBe folded
    columnar
