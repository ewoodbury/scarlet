package com.ewoodbury.scarlet.columnar

import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/** Slots are found for a whole batch before any measure reads them, and a grow moves them. */
final class TestKeySlots extends AnyFlatSpec with Matchers:

  private type Entry = (Option[Long], Option[Long])

  private val fields =
    Vector(ColumnField("k", ColumnKind.Int64), ColumnField("v", ColumnKind.Int64))

  private def longs(values: Seq[Option[Long]]): Column =
    Int64Column.of(
      values.map(_.getOrElse(0L)).toArray,
      Validity.packed(values.map(_.nonEmpty).toArray),
      values.length,
    )

  private def batchOf(rows: Seq[Entry]): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64),
      Vector(longs(rows.map(_._1)), longs(rows.map(_._2))),
      rows.length,
    )

  private def cell(batch: ColumnBatch, ordinal: Int, row: Int): Option[Long] =
    batch.columns.lift(ordinal) match
      case Some(column: Int64Column) => Option.when(column.isValid(row))(column.values(row))
      case other => fail(s"unexpected $other")

  private def check(batches: Seq[Seq[Entry]]): Unit =
    val (_, out) = WideGroup.aggregate(batches.map(batchOf), fields, 0, 1)
    val found = (0 until out.length).map { row =>
      cell(out, 0, row) -> (cell(out, 1, row), cell(out, 2, row))
    }.toMap
    val expected = batches.flatten.groupBy(_._1).map { (key, rows) =>
      val present = rows.flatMap(_._2)
      key -> (Option(rows.size.toLong), Option.when(present.nonEmpty)(present.sum))
    }
    found shouldBe expected
    out.length shouldBe expected.size

  "a key table" should "keep a batch's slots when a far key ends its direct window" in {
    val random = new Random(5)
    val near =
      Seq.fill(6000)((Option(random.nextInt(300).toLong), Option(random.nextInt(9).toLong)))
    val far = near.zipWithIndex.map { case ((key, value), row) =>
      if row > 3000 && row % 5 == 0 then (Option(row * 1000003L), value) else (key, value)
    }
    check(Seq(near, far, near))
  }

  it should "keep them when a null key arrives late" in {
    val random = new Random(6)
    val rows = Seq.tabulate(9000) { row =>
      val key = Option.when(row < 5000 || row % 3 != 0)(random.nextInt(4000).toLong)
      (key, Option.when(row % 7 != 0)(random.nextLong() >> 20))
    }
    check(Seq(rows.take(100), rows.drop(100)))
  }

  it should "add values that are all zero as present" in {
    check(Seq(Seq.tabulate(5000)(row => (Option(row % 700L), Option(0L)))))
    check(Seq(Seq.tabulate(5000)(row => (Option(row % 7L), Option(0L)))))
  }

  "a sum with no key" should "refuse overflow and add the largest values that fit" in {
    val none = Array.emptyLongArray
    val big = Array(Long.MaxValue, -1L, 1L)
    ZeroSums.longs(big, none, 3, true, 0L) shouldBe Long.MaxValue
    an[IllegalArgumentException] should be thrownBy ZeroSums.longs(big, none, 3, true, 1L)
    ZeroSums.longs(Array(Long.MinValue), none, 1, true, 0L) shouldBe Long.MinValue
    an[IllegalArgumentException] should be thrownBy
      ZeroSums.longs(Array(Long.MinValue, -1L), none, 2, true, 0L)
    an[IllegalArgumentException] should be thrownBy
      ZeroSums.ints(Array(1), none, 1, true, Long.MaxValue)
  }
