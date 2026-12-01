package com.ewoodbury.scarlet.execution
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.{WideBatch, WideExpr}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check

/**
 * Decimal columns are scaled longs. Add, multiply, divide, a literal compare, an ungrouped sum, an
 * ungrouped or grouped min and max, a distinct count, and a decimal group key match a row fold. A
 * 19th digit refuses. A null input stays null.
 */
class TestDecimal extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = ScarletConf.get
  private val rows = 4096

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8192,
        threadPoolSize = 2,
        defaultShufflePartitions = 4,
        spillEnabled = false,
      ),
    )
    ScarletRuntime.get.shuffle.clear()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(originalConf)
    ()

  "decimal arithmetic" should "add different scales and keep a null" in {
    val table = WideColumns(
      Vector(
        WideInput.nullableDecimals("a", 4, 2, Array(150L, 0L), Array(true, true)),
        WideInput.nullableDecimals("b", 4, 3, Array(125L, 0L), Array(true, false)),
      ),
    )
    val summed = agree(table, ColumnExpr.Add(0, 1), "sum")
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
    val difference = agree(table, ColumnExpr.Sub(0, 1), "diff")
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
    val product = agree(table, ColumnExpr.Mul(0, 1), "product")
    Check.last(Check.first(product).fields).kind shouldBe ColumnKind.Decimal(4, 2)
    product.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Decimal(4, 2, 375L))
  }

  it should "compare a column with a literal after aligning scales" in {
    val table = WideColumns(
      Vector(WideInput.decimals("a", 3, 2, Array(150L, 160L))),
    ).compute(ColumnExpr.Lit(ColumnLiteral.Decimal(2, 1, 15L)), "mark")
    val compared = agree(table, ColumnExpr.Compare(CompareOp.Eq, 0, 1), "eq")
    compared.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Bool(true), Cell.Bool(false))
  }

  it should "cast between a long and a decimal toward zero" in {
    val ints = WideColumns(Vector(WideInput.ints("n", Array(5, -1))))
    val widened = agree(ints, ColumnExpr.Cast(0, ColumnKind.Decimal(4, 2)), "money")
    widened.map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Decimal(4, 2, 500L),
      Cell.Decimal(4, 2, -100L),
    )
    val money = WideColumns(Vector(WideInput.decimals("m", 4, 2, Array(150L, -150L, -99L))))
    val narrowed = agree(money, ColumnExpr.Cast(0, ColumnKind.Int64), "whole")
    narrowed
      .map(row => Check.last(row.cells)) shouldBe Vector(
      Cell.Int64(1L),
      Cell.Int64(-1L),
      Cell.Int64(0L),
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
    val summed = agree(table, ColumnExpr.Add(0, 1), "sum")
    Check.last(Check.first(summed).fields).kind shouldBe ColumnKind.Decimal(5, 0)
    val expected = Vector.tabulate(rows) { row =>
      if (present(row)) then Cell.Decimal(5, 0, left(row) + right(row)) else Cell.Null
    }
    summed.map(row => Check.last(row.cells)) shouldBe expected
    val product = agree(table, ColumnExpr.Mul(0, 1), "product")
    Check.last(Check.first(product).fields).kind shouldBe ColumnKind.Decimal(6, 0)
    product.map(row => Check.last(row.cells)) shouldBe Vector.tabulate(rows) { row =>
      if (present(row)) then Cell.Decimal(6, 0, left(row) * right(row)) else Cell.Null
    }
  }

  it should "keep a decimal payload through an int join" in {
    val left = DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2)),
        WideInput.decimals("m", 4, 2, Array(150L, 250L)),
      ),
      2,
    )
    val right = DistCollection.ofColumns(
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
    val planned = DistCollection
      .ofColumns(Vector(input), 1)
      .filterColumn(0, ColumnCompare(CompareOp.Gt, ColumnLiteral.Decimal(4, 2, 200L)))
    val kept = collect(planned)
    kept.map(row => Check.first(row.cells)) shouldBe List(Cell.Decimal(4, 2, 250L))
  }

  "an ungrouped decimal sum" should "match a row fold and skip nulls" in {
    val values = Array.tabulate(rows)(row => (row % 1000).toLong)
    val present = Array.tabulate(rows)(row => row != 7)
    val expected = values.indices.foldLeft(0L) { (total, row) =>
      if (present(row)) then total + values(row) else total
    }
    val planned = DistCollection.ofColumns(
      Vector(WideInput.nullableDecimals("a", 4, 0, values, present)),
      4,
    )
    sameSum(planned, 0, expected)
  }

  it should "return zero for an empty column" in {
    val planned = DistCollection.ofColumns(
      Vector(WideInput.decimals("a", 4, 2, Array.emptyLongArray)),
      1,
    )
    sameSum(planned, 0, 0L)
  }

  it should "refuse a total that needs a 19th digit" in {
    val values = Array(600000000000000000L, 600000000000000000L)
    val planned = DistCollection.ofColumns(
      Vector(WideInput.decimals("a", 18, 0, values)),
      1,
    )
    val columnar = the[IllegalArgumentException] thrownBy planned.sumDecimalColumn(0)
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val rowsThrown = the[IllegalArgumentException] thrownBy planned.sumDecimalColumn(0)
    columnar.getMessage shouldBe "decimal value does not fit precision 18"
    rowsThrown.getMessage shouldBe "decimal value does not fit precision 18"
  }

  "an ungrouped decimal min" should "match a row fold and skip nulls" in {
    val values = Array.tabulate(rows)(row => (row % 1000).toLong - 20L)
    val present = Array.tabulate(rows)(row => row != 7)
    val (least, most) = extremes(values, present)
    val planned = DistCollection.ofColumns(
      Vector(WideInput.nullableDecimals("a", 4, 0, values, present)),
      4,
    )
    WideExtremum.minDecimal(planned.plan, 0, QueryContext.compatibility) shouldBe Some(least)
    WideExtremum.maxDecimal(planned.plan, 0, QueryContext.compatibility) shouldBe Some(most)
    val grouped = planned.groupColumns(Vector.empty, Vector(Measure.Min(0), Measure.Max(0)))
    collect(grouped).map(_.cells) shouldBe List(
      Vector(Cell.Int64(rows.toLong), Cell.Decimal(4, 0, least), Cell.Decimal(4, 0, most)),
    )
  }

  it should "return zero from the columnar scan of an empty column, and null from a global group" in {
    val planned = DistCollection.ofColumns(
      Vector(WideInput.decimals("a", 4, 2, Array.emptyLongArray)),
      1,
    )
    WideExtremum.minDecimal(planned.plan, 0, QueryContext.compatibility) shouldBe Some(0L)
    WideExtremum.maxDecimal(planned.plan, 0, QueryContext.compatibility) shouldBe Some(0L)
    val grouped = planned.groupColumns(Vector.empty, Vector(Measure.Min(0), Measure.Max(0)))
    collect(grouped).map(_.cells) shouldBe List(Vector(Cell.Int64(0L), Cell.Null, Cell.Null))
  }

  "a grouped decimal min" should "skip nulls and stay null when a group saw nothing" in {
    val planned = DistCollection.ofColumns(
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
    val planned = DistCollection.ofColumns(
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
    val grouped = planned.groupColumns(Vector.empty, Vector(Measure.Distinct(0)))
    collect(grouped).map(_.cells) shouldBe List(Vector(Cell.Int64(4L), Cell.Int64(2L)))
  }

  "a decimal group key" should "drop a null and sum each present price" in {
    val planned = DistCollection.ofColumns(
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
      case other => throw new IllegalArgumentException(s"grouped row $other")
    } shouldBe List(
      Vector(Cell.Decimal(4, 2, 50L), Cell.Int64(1L), Cell.Int64(2L)),
      Vector(Cell.Decimal(4, 2, 150L), Cell.Int64(2L), Cell.Int64(4L)),
    )
  }

  "a decimal join key" should "match equal unscaled values and skip a null key" in {
    val left = DistCollection.ofColumns(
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
    val right = DistCollection.ofColumns(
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
    val left = DistCollection.ofColumns(
      Vector(
        WideInput.decimals("price", 4, 2, Array(120L)),
        WideInput.ints("id", Array(1)),
      ),
      1,
    )
    val right = DistCollection.ofColumns(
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
    val left = DistCollection.ofColumns(
      Vector(
        WideInput.decimals("price", 4, 2, Array(150L, 50L)),
        WideInput.ints("id", Array(1, 2)),
      ),
      2,
    )
    val right = DistCollection.ofColumns(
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
    val table = WideColumns(
      Vector(
        WideInput.decimals("a", 18, 0, Array(1L)),
        WideInput.decimals("b", 18, 0, Array(1L)),
      ),
    )
    val rowThrown = the[IllegalArgumentException] thrownBy {
      table.compute(ColumnExpr.Add(0, 1), "sum")
    }
    val batchThrown = the[IllegalArgumentException] thrownBy {
      WideExpr.append(WideBatch.encode(table), table.fields, ColumnExpr.Add(0, 1), "sum")
    }
    rowThrown.getMessage should include("does not apply")
    batchThrown.getMessage should include("does not apply")
  }

  it should "store a product whose precisions sum past 18" in {
    val table = WideColumns(
      Vector(
        WideInput.decimals("a", 15, 2, Array(100L)),
        WideInput.decimals("b", 12, 2, Array(100L)),
      ),
    )
    val product = agree(table, ColumnExpr.Mul(0, 1), "product")
    Check.last(Check.first(product).fields).kind shouldBe ColumnKind.Decimal(18, 4)
    product.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Decimal(18, 4, 10000L))
    val negative = WideColumns(
      Vector(
        WideInput.decimals("a", 2, 1, Array(-15L)),
        WideInput.decimals("b", 2, 1, Array(25L)),
      ),
    )
    val signed = agree(negative, ColumnExpr.Mul(0, 1), "product")
    signed.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Decimal(4, 2, -375L))
  }

  it should "refuse a product that needs a 19th digit" in {
    val table = WideColumns(
      Vector(
        WideInput.decimals("a", 15, 2, Array(1000000000000L)),
        WideInput.decimals("b", 12, 2, Array(100000000L)),
      ),
    )
    val rowThrown = the[IllegalArgumentException] thrownBy {
      table.compute(ColumnExpr.Mul(0, 1), "product")
    }
    val batchThrown = the[IllegalArgumentException] thrownBy {
      WideExpr.append(WideBatch.encode(table), table.fields, ColumnExpr.Mul(0, 1), "product")
    }
    rowThrown.getMessage shouldBe "decimal value does not fit precision 18"
    batchThrown.getMessage shouldBe "decimal value does not fit precision 18"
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
    val rowThrown = the[IllegalArgumentException] thrownBy {
      table.compute(ColumnExpr.Mul(0, 1), "product")
    }
    rowThrown.getMessage should include("does not apply")
  }

  it should "promote an int beside a decimal and keep the value exact" in {
    val table = WideColumns(
      Vector(
        WideInput.decimals("a", 4, 2, Array(150L)),
        WideInput.ints("n", Array(2)),
      ),
    )
    val summed = agree(table, ColumnExpr.Add(0, 1), "sum")
    Check.last(Check.first(summed).fields).kind shouldBe ColumnKind.Decimal(13, 2)
    summed.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Decimal(13, 2, 350L))
    val widened = WideColumns(
      Vector(
        WideInput.decimals("a", 4, 2, Array(150L)),
        WideInput.longs("n", Array(3L)),
      ),
    )
    val product = agree(widened, ColumnExpr.Mul(0, 1), "product")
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
    val rowThrown = the[IllegalArgumentException] thrownBy {
      table.compute(ColumnExpr.Mul(0, 1), "product")
    }
    val batchThrown = the[IllegalArgumentException] thrownBy {
      WideExpr.append(WideBatch.encode(table), table.fields, ColumnExpr.Mul(0, 1), "product")
    }
    rowThrown.getMessage shouldBe "decimal value does not fit precision 18"
    batchThrown.getMessage shouldBe "decimal value does not fit precision 18"
  }

  it should "compare a decimal with an int exactly" in {
    val table = WideColumns(
      Vector(
        WideInput.decimals("a", 4, 2, Array(150L, 50L)),
        WideInput.ints("n", Array(1, 1)),
      ),
    )
    val compared = agree(table, ColumnExpr.Compare(CompareOp.Gt, 0, 1), "gt")
    compared.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Bool(true), Cell.Bool(false))
  }

  it should "widen a decimal beside a float to the closest double" in {
    val tenth = java.math.BigDecimal.valueOf(1L, 1).doubleValue()
    val casted = agree(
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
    val product = agree(table, ColumnExpr.Mul(0, 1), "product")
    Check.last(Check.first(product).fields).kind shouldBe ColumnKind.Float64
    product.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Float64(tenth * 3.0))
    val narrow = WideColumns(
      Vector(
        WideInput.decimals("a", 1, 1, Array(1L)),
        WideInput.floats("b", Array(3.0f)),
      ),
    )
    val widened = agree(narrow, ColumnExpr.Mul(0, 1), "product")
    Check.last(Check.first(widened).fields).kind shouldBe ColumnKind.Float64
    widened.map(row => Check.last(row.cells)) shouldBe Vector(Cell.Float64(tenth * 3.0))
  }

  it should "divide at a scale from 4 through 8 and round half away from zero" in {
    val exact = agree(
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
    val tie = agree(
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
    val capped = agree(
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
    val quotient = agree(table, ColumnExpr.Div(0, 1), "q")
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
    val rowThrown = the[IllegalArgumentException] thrownBy {
      zero.compute(ColumnExpr.Div(0, 1), "q")
    }
    val batchThrown = the[IllegalArgumentException] thrownBy {
      WideExpr.append(WideBatch.encode(zero), zero.fields, ColumnExpr.Div(0, 1), "q")
    }
    rowThrown.getMessage shouldBe "divide by zero"
    batchThrown.getMessage shouldBe "divide by zero"
  }

  it should "promote an int divisor and widen a float divisor" in {
    val divided = agree(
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
    val wide = agree(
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
    val narrow = agree(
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
    val rowThrown = the[IllegalArgumentException] thrownBy {
      table.compute(ColumnExpr.Div(0, 1), "q")
    }
    val batchThrown = the[IllegalArgumentException] thrownBy {
      WideExpr.append(WideBatch.encode(table), table.fields, ColumnExpr.Div(0, 1), "q")
    }
    rowThrown.getMessage shouldBe "decimal value does not fit precision 18"
    batchThrown.getMessage shouldBe "decimal value does not fit precision 18"
    val tooWide = WideColumns(
      Vector(
        WideInput.decimals("a", 4, 2, Array(100L)),
        WideInput.longs("n", Array(Long.MaxValue)),
      ),
    )
    val longThrown = the[IllegalArgumentException] thrownBy {
      tooWide.compute(ColumnExpr.Div(0, 1), "q")
    }
    longThrown.getMessage shouldBe "decimal value does not fit precision 18"
  }

  private def agree(table: WideColumns, expr: ColumnExpr, name: String): Vector[WideRow] =
    val computed = table.compute(expr, name).rows
    val (fields, batch) = WideExpr.append(WideBatch.encode(table), table.fields, expr, name)
    WideBatch.decode(batch, fields) shouldBe computed
    computed

  private def sameSum(planned: DistCollection[WideRow], ordinal: Int, expected: Long): Unit =
    val columnar = planned.sumDecimalColumn(ordinal)
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val folded = planned.sumDecimalColumn(ordinal)
    columnar shouldBe expected
    folded shouldBe expected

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

  private def collect(planned: DistCollection[WideRow]): List[WideRow] =
    val columnar = planned.collect().toList
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val folded = planned.collect().toList
    columnar shouldBe folded
    columnar
