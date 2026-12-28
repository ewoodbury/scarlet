package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/** Fused decimal add, subtract, and multiply against `BigDecimal`, one row at a time. */
@SuppressWarnings(
  Array("org.wartremover.warts.SeqApply", "org.wartremover.warts.IterableOps"),
)
class TestNarrowDecimal extends AnyFlatSpec with Matchers:
  import ColumnExpr.*

  private val rows = 9_001 // more than two chunks, with a ragged tail

  private def table(nulls: Boolean, length: Int): WideColumns =
    val random = new scala.util.Random(11)
    def flags(step: Int) = Array.tabulate(length)(row => !nulls || row % step != 0)
    WideColumns(
      Vector(
        WideInput.ownedDecimals(
          "price",
          12,
          2,
          Array.fill(length)(random.nextInt(20_000_000).toLong - 10_000_000L),
          flags(7),
        ),
        WideInput.ownedDecimals(
          "discount",
          4,
          3,
          Array.fill(length)(random.nextInt(2000).toLong - 1000L),
          flags(5),
        ),
        WideInput.nullableInts("n", Array.tabulate(length)(row => row % 97 - 40), flags(11)),
      ),
    )

  private def number(cell: Cell): Option[BigDecimal] = cell match
    case Cell.Decimal(_, scale, value) => Some(BigDecimal(BigInt(value), scale))
    case Cell.Int32(value) => Some(BigDecimal(value))
    case _ => None

  private val steps = Vector(
    Step.Compute(Lit(ColumnLiteral.Int32(1)), "one"), // 3
    Step.Compute(Sub(3, 1), "left"), // 4
    Step.Compute(Mul(0, 4), "net"), // 5
    Step.Compute(Lit(ColumnLiteral.Decimal(3, 1, 25L)), "rate"), // 6
    Step.Compute(Add(1, 6), "more"), // 7
    Step.Compute(Mul(6, 0), "scaled"), // 8
    Step.Compute(Sub(0, 1), "gap"), // 9
    Step.Compute(Mul(1, 2), "counted"), // 10
    Step.Compute(Add(5, 2), "shifted"), // 11
  )

  private def expected(row: Row): Vector[Option[BigDecimal]] =
    val price = number(row.cells(0))
    val discount = number(row.cells(1))
    val n = number(row.cells(2))
    val rate = BigDecimal("2.5")
    val net = price.zip(discount).map((p, d) => p * (BigDecimal(1) - d))
    Vector(
      discount.map(BigDecimal(1) - _),
      net,
      Some(rate),
      discount.map(_ + rate),
      price.map(_ * rate),
      price.zip(discount).map((p, d) => p - d),
      discount.zip(n).map((d, k) => d * k),
      net.zip(n).map((a, k) => a + k),
    )

  private def check(nulls: Boolean, length: Int, filter: Boolean): Unit =
    val source = table(nulls, length)
    val keep = Step.Filter(2, ColumnCompare(CompareOp.Ge, ColumnLiteral.Int32(0)))
    val all = if filter then keep +: steps else steps
    val batch = WideBatch.encode(source)
    val (fields, out) = NarrowPipeline.run(source.fields, batch, all)
    val kept = source.rows.filter(row => !filter || number(row.cells(2)).exists(_ >= 0))
    WideBatch.decode(out, fields).map(_.cells.drop(4).map(number)) shouldBe kept.map(expected)
    NarrowPipeline.fusesAll(source.fields, batch, all) shouldBe true

  "a fused decimal pass" should "match exact arithmetic with and without nulls and filters" in {
    for
      nulls <- Vector(false, true)
      length <- Vector(0, 1, 4096, rows)
      filter <- Vector(false, true)
    do check(nulls, length, filter)
  }

  it should "refuse a value past the result's precision with the same message" in {
    val wide = 999_999_999_999_999_999L
    def attempt(values: Array[Long], expr: ColumnExpr): ColumnBatch =
      val source = WideColumns(Vector(WideInput.ownedDecimals("a", 18, 0, values)))
      val lit = Step.Compute(Lit(ColumnLiteral.Int32(3)), "three")
      NarrowPipeline
        .run(source.fields, WideBatch.encode(source), Vector(lit, Step.Compute(expr, "x")))
        ._2
    val message = "decimal value does not fit precision 18"
    Vector(Mul(0, 1), Mul(1, 0), Mul(0, 0), Add(0, 1), Add(0, 0)).foreach { expr =>
      (the[IllegalArgumentException] thrownBy attempt(Array(1L, wide), expr)).getMessage shouldBe
        message
      attempt(Array(1L, 2L), expr).length shouldBe 2
    }
    // The product wraps to a small number in 64 bits.
    the[IllegalArgumentException] thrownBy attempt(Array(1L << 32), Mul(0, 0)) should have message
      message
  }

  it should "read a decimal literal and a fused product as doubles" in {
    val source = table(nulls = false, 100)
    val more = steps ++ Vector(
      Step.Compute(Cast(5, ColumnKind.Float64), "netDouble"),
      Step.Compute(Cast(6, ColumnKind.Float64), "rateDouble"),
    )
    val (fields, out) = NarrowPipeline.run(source.fields, WideBatch.encode(source), more)
    WideBatch.decode(out, fields).zip(source.rows).foreach { (row, in) =>
      val net = expected(in)(1).map(_.toDouble)
      row.cells(12) shouldBe net.fold(Cell.Null)(Cell.Float64(_))
      row.cells(13) shouldBe Cell.Float64(2.5)
    }
  }
