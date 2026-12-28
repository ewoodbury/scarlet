package com.ewoodbury.scarlet.columnar

import scala.util.Try

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{DecimalRules, Measure}
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/** The null-free decimal loop and the small-dictionary group path against row-at-a-time rules. */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.SeqApply",
    "org.wartremover.warts.IterableOps",
    "org.wartremover.warts.Var",
  ),
)
class TestLeadGroupAndDecimalLoops extends AnyFlatSpec with Matchers:

  private def column(precision: Int, scale: Int, values: Array[Long]): DecimalColumn =
    DecimalColumn.of(precision, scale, values, Validity.allValid(values.length), values.length)

  private def longs(column: Column): Vector[Long] = column match
    case c: DecimalColumn => c.values.take(c.length).toVector
    case other => fail(s"expected a decimal, got $other")

  "A decimal loop" should "store what the row rule stores and refuse what it refuses" in {
    val random = new scala.util.Random(3)
    val shapes = Seq((15, 2), (10, 0), (18, 0), (18, 4), (9, 9), (1, 0), (12, 6), (18, 18))
    val ops = Seq(
      DecimalRules.Op.AddCapped,
      DecimalRules.Op.SubtractCapped,
      DecimalRules.Op.Multiply,
      DecimalRules.Op.Divide,
    )
    var stored = 0
    var refused = 0
    for (lp, ls) <- shapes; (rp, rs) <- shapes; op <- ops; digits <- Seq(2, 6, 18) do
      DecimalRules.resultKind(op, lp, ls, rp, rs).foreach {
        case kind @ ColumnKind.Decimal(precision, scale) =>
          def draw(p: Int): Long =
            val limit = DecimalRules.pow10(math.min(p, digits))
            random.nextInt(8) match
              case 0 => limit - 1
              case 1 => 1 - limit
              case _ => random.nextLong() % limit
          val left = Array.fill(5)(draw(lp))
          val right = Array.fill(5)(draw(rp))
          val expected = Try(left.zip(right).toVector.map { (l, r) =>
            DecimalRules.apply(op, l, ls, r, rs, precision, scale)
          })
          val got = Try(
            longs(WideDecimal.arithmetic(column(lp, ls, left), column(rp, rs, right), kind, 5, op)),
          )
          if expected.isSuccess then stored += 1 else refused += 1
          got.toOption shouldBe expected.toOption
          got.failed.toOption.map(_.getMessage) shouldBe expected.failed.toOption.map(_.getMessage)
        case other => fail(s"unexpected kind $other")
      }
    stored should be > 100
    refused should be > 100
  }

  "Grouped decimal sums" should "add what a checked row loop adds and refuse what it refuses" in {
    val random = new scala.util.Random(9)
    val kind = ColumnKind.Decimal(18, 0)
    val fields =
      Vector(ColumnField("k", ColumnKind.Int32), ColumnField("a", kind), ColumnField("b", kind))
    val limit = DecimalRules.pow10(DecimalRules.MaxPrecision)
    var stored = 0
    var refused = 0
    for digits <- Seq(3, 14, 15, 16, 17, 18); nulls <- Seq(false, true); _ <- 1 to 12 do
      val top = DecimalRules.pow10(digits)
      def draw(): Option[Long] =
        if nulls && random.nextInt(5) == 0 then None
        else Some(if random.nextInt(40) == 0 then top - 1 else random.nextLong() % top)
      val data = Vector.fill(3)(Vector.fill(70)((random.nextInt(3), draw(), draw())))
      val batches = data.map { part =>
        def decimals(cells: Vector[Option[Long]]) = DecimalColumn.of(
          18,
          0,
          cells.map(_.getOrElse(0L)).toArray,
          Validity.packed(cells.map(_.isDefined).toArray),
          cells.length,
        )
        val columns =
          Vector[Column](
            Int32Column(part.map(_._1)),
            decimals(part.map(_._2)),
            decimals(part.map(_._3)),
          )
        new ColumnBatch(columns.map(_.logicalType), columns, part.length)
      }
      def sumOf(cells: Vector[Option[Long]]): Option[Option[Long]] =
        cells.flatten.foldLeft(Option(Option.empty[Long])) { (held, value) =>
          held.map(_.fold(value)(_ + value)).filter(_.abs < limit).map(Some(_))
        }
      val sums = data.flatten.groupBy(_._1).map { (key, rows) =>
        key -> (sumOf(rows.map(_._2)), sumOf(rows.map(_._3)))
      }
      val got =
        Try(WideGroup.listed(batches, fields, Vector(0), Vector(Measure.Sum(1), Measure.Sum(2))))
      if sums.values.exists((a, b) => a.isEmpty || b.isEmpty) then
        refused += 1
        got.isFailure shouldBe true
      else
        stored += 1
        val (outFields, out) = got.get.getOrElse(fail("a decimal sum was refused"))
        val rows = WideBatch.decode(out, outFields).map { row =>
          def at(ordinal: Int): Option[Long] = row.cells(ordinal) match
            case Cell.Decimal(_, _, value) => Some(value)
            case Cell.Null => None
            case other => fail(s"expected a decimal, got $other")
          (row.cells(0), (at(2), at(3)))
        }
        rows.toMap shouldBe sums.map { (key, pair) =>
          Cell.Int32(key) -> (pair._1.flatten, pair._2.flatten)
        }
    stored should be > 30
    refused should be > 20
  }

  "Two string keys" should "group the same with small and with large dictionaries" in {
    val random = new scala.util.Random(5)
    val fields = Vector(
      ColumnField("a", ColumnKind.Utf8),
      ColumnField("b", ColumnKind.Utf8),
      ColumnField("v", ColumnKind.Int64),
    )
    for distinct <- Seq(3, 400); rows <- Seq(0, 1, 5000) do
      def text(): Option[String] =
        if random.nextInt(9) == 0 then None else Some(s"k${random.nextInt(distinct)}")
      val data = Vector.fill(3)(Vector.fill(rows)((text(), text(), random.nextInt(100).toLong)))
      val batches = data.map { part =>
        val columns = Vector[Column](
          DictUtf8Column.fromNullable(part.map(_._1)),
          DictUtf8Column.fromNullable(part.map(_._2)),
          Int64Column(part.map(_._3)),
        )
        new ColumnBatch(columns.map(_.logicalType), columns, rows)
      }
      val (_, out) = WideGroup
        .listed(batches, fields, Vector(0, 1), Vector(Measure.Sum(2)))
        .getOrElse(fail("two string keys were refused"))
      def textAt(ordinal: Int, row: Int): Option[String] = out.columns(ordinal) match
        case c: DictUtf8Column => if c.isValid(row) then Some(c.dictionary(c.codes(row))) else None
        case other => fail(s"expected text, got $other")
      def longAt(ordinal: Int, row: Int): Long = out.columns(ordinal) match
        case c: Int64Column => c.values(row)
        case other => fail(s"expected a long, got $other")
      val got = Vector.tabulate(out.length)(row =>
        (textAt(0, row), textAt(1, row)) -> (longAt(2, row), longAt(3, row)),
      )
      got.map(_._1).distinct.size shouldBe got.size
      got.toMap shouldBe data.flatten.groupBy(row => (row._1, row._2)).map { (key, found) =>
        key -> (found.size.toLong, found.map(_._3).sum)
      }
  }
