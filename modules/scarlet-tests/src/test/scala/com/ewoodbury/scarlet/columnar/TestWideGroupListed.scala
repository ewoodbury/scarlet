package com.ewoodbury.scarlet.columnar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{GroupList, Measure}
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/**
 * A listed group of int and long sums, mins, maxes, and present counts on one int or long key runs
 * on the [[WideGroup]] key table and gives the same groups and fields as [[WideGroupList]]: a null
 * key folds into one null group, a null measure counts but leaves sum, min, and max alone, and a
 * present count is zero for a key whose values are all null. A list with no key is one group on the
 * same
 * accumulators. A list on one string key, or on two keys, uses the string, pair, or mixed key
 * table. One int or long key with no measures is a count-only list on the same table. Other lists
 * stay on [[WideGroupList]].
 */
final class TestWideGroupListed extends AnyFlatSpec with Matchers:

  private def cell(column: Column, row: Int): Option[Long] =
    if (!column.isValid(row)) then None
    else
      column match
        case c: Int32Column => Some(c.values(row).toLong)
        case c: Int64Column => Some(c.values(row))
        case c: DecimalColumn => Some(c.values(row))
        case c: DictUtf8Column => Some(c.dictionary(c.codes(row)).hashCode.toLong)
        case c: Float64Column => Some(java.lang.Double.doubleToLongBits(c.values(row)))
        case c: Float32Column => Some(java.lang.Float.floatToIntBits(c.values(row)).toLong)
        case other => fail(s"unexpected $other")

  private def rows(batch: ColumnBatch): Set[Vector[Option[Long]]] =
    (0 until batch.length).map(row => batch.columns.toVector.map(cell(_, row))).toSet

  private val n = 5000
  private def ints(f: Int => Int, nulls: Int): Int32Column =
    Int32Column.fromNullable((0 until n).map(i => if i % nulls == 0 then None else Some(f(i))))
  private def longs(f: Int => Long, nulls: Int): Int64Column =
    Int64Column.fromNullable((0 until n).map(i => if i % nulls == 0 then None else Some(f(i))))

  private def batches(longKey: Boolean): Seq[ColumnBatch] =
    val key: Column = if longKey then longs(i => (i % 97).toLong << 40, 31) else ints(_ % 97, 31)
    val columns = Vector[Column](
      key,
      ints(i => (i * 7919) % 2001 - 1000, 7),
      // Large long values whose per-group sums fit in a Long (about 52 terms of 2e16).
      longs(i => ((i * 7919) % 2001 - 1000).toLong * (Long.MaxValue / 1000000), 5),
      ints(_ => 0, 1),
    )
    val all = new ColumnBatch(columns.map(_.logicalType), columns, n)
    ColumnBatches.slice(all, 2000)

  private def fields(longKey: Boolean) = Vector(
    ColumnField("k", if longKey then ColumnKind.Int64 else ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
    ColumnField("big", ColumnKind.Int64),
    ColumnField("none", ColumnKind.Int32),
  )

  "a listed int and long group" should "match the list fold for int and long keys" in {
    val measures = Vector(
      Measure.Sum(1),
      Measure.Present(1),
      Measure.Min(2),
      Measure.Max(1),
      Measure.Sum(2),
      Measure.Present(2),
      Measure.Present(3),
      Measure.Max(3),
    )
    Seq(false, true).foreach { longKey =>
      val input = batches(longKey)
      val (out, batch) = WideGroup.listed(input, fields(longKey), Vector(0), measures).get
      val (expectedFields, expected) =
        WideGroupList.aggregate(input, fields(longKey), Vector(0), measures)
      out shouldBe expectedFields
      batch.schema shouldBe expected.schema
      rows(batch) shouldBe rows(expected)
    }
  }

  it should "leave a distinct, a float, and three keys with a distinct to the list fold" in {
    val f = fields(false) :+ ColumnField("d", ColumnKind.Float64)
    WideGroup.listed(Seq.empty, f, Vector(0), Vector(Measure.Distinct(1))).isEmpty shouldBe true
    val (floatOut, floatBatch) =
      WideGroup.listed(Seq.empty, f, Vector(0), Vector(Measure.Sum(4))).get
    val (floatExpectedFields, floatExpected) =
      WideGroupList.aggregate(Seq.empty, f, Vector(0), Vector(Measure.Sum(4)))
    floatOut shouldBe floatExpectedFields
    floatBatch.schema shouldBe floatExpected.schema
    WideGroup
      .listed(Seq.empty, f, Vector(0, 1, 3), Vector(Measure.Sum(2), Measure.Distinct(1)))
      .isEmpty shouldBe true
  }

  it should "average a float in first-seen order like the cell fold" in {
    val count = 64
    val keys = Int64Column.fromNullable((0 until count).map { i =>
      if i % 9 == 0 then None else Some(if i < 20 then 5L else (i % 7).toLong)
    })
    val values = Float64Column.fromNullable((0 until count).map { i =>
      if i % 4 == 0 then None
      else if i == 5 then Some(Double.NaN)
      else if i == 6 then Some(-0.0)
      else Some((i % 5) - 2.0)
    })
    val hosts = DictUtf8Column.fromNullable((0 until count).map { i =>
      if i % 8 == 0 then None
      else Some(if i < 16 then "b" else if i % 3 == 0 then "" else s"a${i % 5}")
    })
    val second = Int32Column.fromNullable((0 until count).map { i =>
      if i % 6 == 0 then None else Some(i % 3)
    })
    val columns = Vector[Column](keys, values, hosts, second)
    val input = ColumnBatches.slice(
      new ColumnBatch(columns.map(_.logicalType), columns, count),
      5,
    )
    val f = Vector(
      ColumnField("k", ColumnKind.Int64),
      ColumnField("q", ColumnKind.Float64),
      ColumnField("t", ColumnKind.Utf8),
      ColumnField("n", ColumnKind.Int32),
    )
    val averaged = Vector(Measure.Sum(1), Measure.Present(1))
    sameFold(input, f, Vector(0), averaged)
    val withHost = Vector(Measure.Sum(1), Measure.Present(1), Measure.Min(2))
    sameFold(input, f, Vector(2), withHost)
    val paired = Vector(Measure.Sum(1), Measure.Present(1), Measure.Sum(3))
    sameFold(input, f, Vector(0, 3), paired)
    sameFold(input, f, Vector.empty, averaged)
    sameFold(Seq.empty, f, Vector.empty, averaged)
    sameFold(Seq.empty, f, Vector(0), averaged)
    Seq((Vector(0), averaged), (Vector(2), withHost), (Vector(0, 3), paired)).foreach {
      (keys, measures) =>
        val (out, batch) = WideGroup.listed(input, f, keys, measures).get
        val (expectedFields, expected) = WideGroupList.aggregate(input, f, keys, measures)
        out shouldBe expectedFields
        batch.schema shouldBe expected.schema
        rows(batch) shouldBe rows(expected)
    }
  }

  it should "list a count-only group on one int or long key like the list fold" in {
    Seq(false, true).foreach { longKey =>
      val input = batches(longKey)
      val (out, batch) =
        WideGroup.listed(input, fields(longKey), Vector(0), Vector.empty[Measure]).get
      val (expectedFields, expected) =
        WideGroupList.aggregate(input, fields(longKey), Vector(0), Vector.empty[Measure])
      out shouldBe expectedFields
      batch.schema shouldBe expected.schema
      rows(batch) shouldBe rows(expected)
    }
  }

  it should "count several int and string keys in first-seen order, keeping null parts" in {
    val firstKeys = Int32Column.fromNullable(Seq(Some(1), None, Some(1), Some(2), Some(2)))
    val firstLongs =
      Int64Column.fromNullable(Seq(Some(10L), Some(10L), Some(11L), None, Some(10L)))
    val firstText =
      DictUtf8Column.fromNullable(Seq(Some("a"), Some("a"), Some("a"), Some(""), Some("b")))
    val first = Vector[Column](firstKeys, firstLongs, firstText)
    val secondKeys = Int32Column.fromNullable(Seq(Some(2), Some(3), Some(1)))
    val secondLongs = Int64Column.fromNullable(Seq(Some(10L), Some(4L), Some(11L)))
    val secondText = DictUtf8Column.fromNullable(Seq(Some("b"), Some("a"), Some("a")))
    val second = Vector[Column](secondKeys, secondLongs, secondText)
    val fields = Vector(
      ColumnField("a", ColumnKind.Int32),
      ColumnField("b", ColumnKind.Int64),
      ColumnField("t", ColumnKind.Utf8),
    )
    val batches = Seq(
      new ColumnBatch(first.map(_.logicalType), first, 5),
      new ColumnBatch(second.map(_.logicalType), second, 3),
    )
    sameFold(batches, fields, Vector(0, 1, 2), Vector.empty)
    sameFold(Seq.empty, fields, Vector(0, 1, 2), Vector.empty)
    sameFold(batches.take(1), fields, Vector.empty, Vector.empty)
    sameFold(Seq.empty, fields, Vector.empty, Vector.empty)
  }

  it should "fold a global list (no key) into one group like the list fold, empty input too" in {
    val measures = Vector(
      Measure.Sum(1),
      Measure.Present(2),
      Measure.Min(1),
      Measure.Max(2),
      Measure.Present(3),
      Measure.Max(3),
    )
    Seq(batches(false), Seq.empty[ColumnBatch]).foreach { input =>
      val (out, batch) = WideGroup.listed(input, fields(false), Vector.empty, measures).get
      val (expectedFields, expected) =
        WideGroupList.aggregate(input, fields(false), Vector.empty, measures)
      out shouldBe expectedFields
      batch.schema shouldBe expected.schema
      batch.length shouldBe 1
      rows(batch) shouldBe rows(expected)
    }
    val f = fields(false)
    WideGroup.listed(Seq.empty, f, Vector.empty, Vector(Measure.Distinct(1))).isEmpty shouldBe true
  }

  it should "fold a global sum-only list like the list fold" in {
    val count = n
    val ints = Int32Column.fromNullable(
      (0 until count).map(i => if i % 7 == 0 then None else Some((i * 7919) % 2001 - 1000)),
    )
    // Bounded long values: a single global sum over all rows must fit in a Long.
    val big = Int64Column.fromNullable(
      (0 until count).map(i =>
        if i % 5 == 0 then None else Some(((i * 7919) % 2001 - 1000).toLong * 1000000L),
      ),
    )
    val none = Int32Column.fromNullable((0 until count).map(_ => None))
    val dense =
      Int32Column.of(Array.tabulate(count)(i => i - 2500), Validity.allValid(count), count)
    val floats = Float32Column.fromNullable(
      (0 until count).map(i => if i % 13 == 0 then None else Some((i % 50).toFloat - 25)),
    )
    val doubles = Float64Column.fromNullable(
      (0 until count).map(i => if i % 11 == 0 then None else Some((i % 40).toDouble - 20)),
    )
    val columns = Vector[Column](ints, big, none, dense, floats, doubles)
    val input = ColumnBatches.slice(
      new ColumnBatch(columns.map(_.logicalType), columns, count),
      2000,
    )
    val f = Vector(
      ColumnField("v", ColumnKind.Int32),
      ColumnField("big", ColumnKind.Int64),
      ColumnField("none", ColumnKind.Int32),
      ColumnField("dense", ColumnKind.Int32),
      ColumnField("f", ColumnKind.Float32),
      ColumnField("d", ColumnKind.Float64),
    )
    val measures = Vector(
      Measure.Sum(0),
      Measure.Sum(1),
      Measure.Sum(2),
      Measure.Sum(3),
      Measure.Sum(4),
      Measure.Sum(5),
    )
    Seq(input, input.take(1), Seq.empty[ColumnBatch]).foreach { batches =>
      val (out, batch) = WideGroup.listed(batches, f, Vector.empty, measures).get
      val (expectedFields, expected) = WideGroupList.aggregate(batches, f, Vector.empty, measures)
      out shouldBe expectedFields
      batch.schema shouldBe expected.schema
      batch.length shouldBe 1
      rows(batch) shouldBe rows(expected)
    }
  }

  it should "group a list on one string key like the list fold, keeping a null key group" in {
    val measures = Vector(Measure.Sum(1), Measure.Present(2), Measure.Min(1), Measure.Max(2))
    val text = DictUtf8Column.fromNullable(
      (0 until n).map(i =>
        if i % 29 == 0 then None else Some(if i % 41 == 0 then "" else s"k${i % 53}"),
      ),
    )
    val f = ColumnField("k", ColumnKind.Utf8) +: fields(false).drop(1)
    val input = batches(false)
      .zip(ColumnBatches.slice(new ColumnBatch(Vector(text.logicalType), Vector(text), n), 2000))
      .map { (batch, keys) =>
        val columns = keys.columns.toVector.take(1) ++ batch.columns.toVector.drop(1)
        new ColumnBatch(columns.map(_.logicalType), columns, batch.length)
      }
    val (out, batch) = WideGroup.listed(input, f, Vector(0), measures).get
    val (expectedFields, expected) = WideGroupList.aggregate(input, f, Vector(0), measures)
    out shouldBe expectedFields
    batch.schema shouldBe expected.schema
    rows(batch) shouldBe rows(expected)
  }

  it should "group a list on two keys, int and long or with a string, like the list fold" in {
    val measures = Vector(Measure.Sum(2), Measure.Present(1), Measure.Max(1))
    val text = DictUtf8Column.fromNullable(
      (0 until n).map(i => if i % 23 == 0 then None else Some(s"t${i % 7}")),
    )
    val withText = batches(true)
      .zip(
        ColumnBatches.slice(new ColumnBatch(Vector(text.logicalType), Vector(text), n), 2000),
      )
      .map { (batch, extra) =>
        val columns = batch.columns.toVector ++ extra.columns.toVector
        new ColumnBatch(columns.map(_.logicalType), columns, batch.length)
      }
    val f = fields(true) :+ ColumnField("t", ColumnKind.Utf8)
    Seq(Vector(0, 3), Vector(4, 0), Vector(4, 3)).foreach { keys =>
      val (out, batch) = WideGroup.listed(withText, f, keys, measures).get
      val (expectedFields, expected) = WideGroupList.aggregate(withText, f, keys, measures)
      out shouldBe expectedFields
      batch.schema shouldBe expected.schema
      rows(batch) shouldBe rows(expected)
    }
  }

  it should "keep string mins and maxes on the key tables like the list fold" in {
    val text = DictUtf8Column.fromNullable(
      (0 until n).map(i =>
        if i % 11 == 0 then None else Some(if i % 5 == 0 then "" else s"s${i % 97}"),
      ),
    )
    val withText = batches(true)
      .zip(
        ColumnBatches.slice(new ColumnBatch(Vector(text.logicalType), Vector(text), n), 2000),
      )
      .map { (batch, extra) =>
        val columns = batch.columns.toVector ++ extra.columns.toVector
        new ColumnBatch(columns.map(_.logicalType), columns, batch.length)
      }
    val f = fields(true) :+ ColumnField("t", ColumnKind.Utf8)
    val measures = Vector(Measure.Min(4), Measure.Max(4), Measure.Present(4), Measure.Sum(2))
    Seq(Vector(0), Vector(4), Vector(0, 3), Vector.empty[Int]).foreach { keys =>
      val (out, batch) = WideGroup.listed(withText, f, keys, measures).get
      val (expectedFields, expected) = WideGroupList.aggregate(withText, f, keys, measures)
      out shouldBe expectedFields
      rows(batch) shouldBe rows(expected)
    }
    WideGroup.listed(Seq.empty, f, Vector(0), Vector(Measure.Sum(4))).isEmpty shouldBe true
  }

  it should "group a list on three keys, and count only on two or three, like the list fold" in {
    val text = DictUtf8Column.fromNullable(
      (0 until n).map(i =>
        if i % 19 == 0 then None else Some(if i % 6 == 0 then "" else s"k${i % 5}"),
      ),
    )
    val withText = batches(true)
      .zip(
        ColumnBatches.slice(new ColumnBatch(Vector(text.logicalType), Vector(text), n), 2000),
      )
      .map { (batch, extra) =>
        val columns = batch.columns.toVector ++ extra.columns.toVector
        new ColumnBatch(columns.map(_.logicalType), columns, batch.length)
      }
    val f = fields(true) :+ ColumnField("t", ColumnKind.Utf8)
    val measures = Vector(Measure.Sum(2), Measure.Present(1), Measure.Min(4))
    Seq(
      (Vector(0, 3, 4), measures),
      (Vector(4, 0, 1), measures),
      (Vector(0, 3, 4), Vector.empty[Measure]),
      (Vector(4, 3), Vector.empty[Measure]),
    ).foreach { (keys, list) =>
      val (out, batch) = WideGroup.listed(withText, f, keys, list).get
      val (expectedFields, expected) = WideGroupList.aggregate(withText, f, keys, list)
      out shouldBe expectedFields
      batch.schema shouldBe expected.schema
      rows(batch) shouldBe rows(expected)
      sameFold(withText, f, keys, list)
    }
  }

  it should "sum, bound, and count a decimal like the list fold" in {
    val measures = Vector(Measure.Sum(1), Measure.Present(1), Measure.Min(1), Measure.Max(1))
    val (input, f) = decimalKey()
    val (out, batch) = WideGroup.listed(input, f, Vector(0), measures).get
    val (expectedFields, expected) = WideGroupList.aggregate(input, f, Vector(0), measures)
    out shouldBe expectedFields
    batch.schema shouldBe expected.schema
    rows(batch) shouldBe rows(expected)
    val global = WideGroup.listed(input, f, Vector.empty, measures).get
    val globalExpected = WideGroupList.aggregate(input, f, Vector.empty, measures)
    global._1 shouldBe globalExpected._1
    global._2.schema shouldBe globalExpected._2.schema
    rows(global._2) shouldBe rows(globalExpected._2)
    val sums = Vector(Measure.Sum(1))
    val summed = WideGroup.listed(input, f, Vector.empty, sums).get
    val summedExpected = WideGroupList.aggregate(input, f, Vector.empty, sums)
    rows(summed._2) shouldBe rows(summedExpected._2)
    val empty = WideGroup.listed(Seq.empty, f, Vector.empty, measures).get
    val emptyExpected = WideGroupList.aggregate(Seq.empty, f, Vector.empty, measures)
    empty._2.schema shouldBe emptyExpected._2.schema
    rows(empty._2) shouldBe rows(emptyExpected._2)
    val vacant = WideGroup.listed(Seq.empty, f, Vector(0), measures).get
    val vacantExpected = WideGroupList.aggregate(Seq.empty, f, Vector(0), measures)
    vacant._2.schema shouldBe vacantExpected._2.schema
    vacant._2.length shouldBe 0
    vacantExpected._2.length shouldBe 0
  }

  it should "sum a decimal on two keys and leave a decimal key on the list fold" in {
    val measures = Vector(Measure.Sum(2), Measure.Min(2))
    val (input, f) = decimalAndName()
    Seq(Vector(0, 1), Vector(1, 0)).foreach { keys =>
      val (out, batch) = WideGroup.listed(input, f, keys, measures).get
      val (expectedFields, expected) = WideGroupList.aggregate(input, f, keys, measures)
      out shouldBe expectedFields
      batch.schema shouldBe expected.schema
      rows(batch) shouldBe rows(expected)
    }
    WideGroup.listed(Seq.empty, f, Vector(2), Vector(Measure.Sum(0))).isEmpty shouldBe true
    WideGroup
      .listed(Seq.empty, f, Vector(0), Vector(Measure.Sum(2), Measure.Distinct(0)))
      .isEmpty shouldBe true
  }

  it should "sum decimals past 18 digits and still take the min" in {
    val huge = Array.fill(6)(200000000000000000L)
    val column = DecimalColumn.of(18, 0, huge, Validity.allValid(huge.length), huge.length)
    val key = Int32Column.fromNullable((0 until huge.length).map(_ => Some(1)))
    val columns = Vector[Column](key, column)
    val input = Seq(new ColumnBatch(columns.map(_.logicalType), columns, huge.length))
    val f = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("q", ColumnKind.Decimal(18, 0)),
    )
    val summed = WideGroup.listed(input, f, Vector(0), Vector(Measure.Sum(1))).get
    val folded = WideGroupList.aggregate(input, f, Vector(0), Vector(Measure.Sum(1)))
    Vector(summed, folded).foreach { (fields, batch) =>
      val at = fields.indexWhere(_.kind == ColumnKind.Decimal(38, 0))
      WideBatch.cellAt(batch, fields, at, 0) shouldBe
        Cell.WideDecimal(38, 0, new java.math.BigInteger("1200000000000000000"))
    }
    val (out, batch) = WideGroup.listed(input, f, Vector(0), Vector(Measure.Min(1))).get
    val (expectedFields, expected) =
      WideGroupList.aggregate(input, f, Vector(0), Vector(Measure.Min(1)))
    out shouldBe expectedFields
    batch.schema shouldBe expected.schema
    rows(batch) shouldBe rows(expected)
  }

  it should "sum a decimal after the key table grows past its first window" in {
    val groups = 40
    val count = groups * 2
    val keyValues = (0 until count).map(row => Some(row % groups))
    val keys = Int32Column.fromNullable(keyValues)
    val qty = DecimalColumn.of(
      15,
      2,
      Array.tabulate(count)(row => (row % groups).toLong + 1L),
      Validity.allValid(count),
      count,
    )
    val columns = Vector[Column](keys, qty)
    val input = sliced(columns, count)
    val f = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("q", ColumnKind.Decimal(15, 2)),
    )
    val measures = Vector(Measure.Sum(1), Measure.Min(1))
    val (out, batch) = WideGroup.listed(input, f, Vector(0), measures).get
    val (expectedFields, expected) = WideGroupList.aggregate(input, f, Vector(0), measures)
    out shouldBe expectedFields
    batch.schema shouldBe expected.schema
    rows(batch) shouldBe rows(expected)
    val names = DictUtf8Column.fromNullable(keyValues.map(_.map(value => "n" + value.toString)))
    val paired = sliced(Vector(keys, names, qty), count)
    val fields = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("name", ColumnKind.Utf8),
      ColumnField("q", ColumnKind.Decimal(15, 2)),
    )
    val both = Vector(Measure.Sum(2), Measure.Min(2))
    val (pairOut, pairBatch) = WideGroup.listed(paired, fields, Vector(0, 1), both).get
    val (pairFields, pairExpected) = WideGroupList.aggregate(paired, fields, Vector(0, 1), both)
    pairOut shouldBe pairFields
    pairBatch.schema shouldBe pairExpected.schema
    rows(pairBatch) shouldBe rows(pairExpected)
  }

  it should "sum and count distinct longs through hash and set growth" in {
    val count = 4000
    val keyValues = (0 until count).map { i =>
      if i % 23 == 0 then None
      else if i % 3 == 0 then Some(1L)
      else
        Some(
          if i % 29 == 0 then 0L
          else if i % 31 == 0 then Long.MinValue
          else (i % 500).toLong,
        )
    }
    val measureValues = (0 until count).map { i =>
      if i % 11 == 0 then None
      else Some(if i % 13 == 0 then 0L else (i % 97).toLong - 40L)
    }
    val distinctValues = (0 until count).map { i =>
      if i % 7 == 0 then None
      else
        val cycle = i % 40
        Some(if cycle == 0 then 0L else if cycle == 1 then Long.MinValue else cycle.toLong)
    }
    val columns = Vector[Column](
      Int64Column.fromNullable(keyValues),
      Int64Column.fromNullable(measureValues),
      Int64Column.fromNullable(distinctValues),
    )
    val all = new ColumnBatch(columns.map(_.logicalType), columns, count)
    val input = ColumnBatches.slice(all, 1500)
    val f = Vector(
      ColumnField("k", ColumnKind.Int64),
      ColumnField("v", ColumnKind.Int64),
      ColumnField("d", ColumnKind.Int64),
    )
    val measures = Vector(Measure.Sum(1), Measure.Distinct(2))
    val (out, batch) = WideGroup.listed(input, f, Vector(0), measures).get
    val (expectedFields, expected) = WideGroupList.aggregate(input, f, Vector(0), measures)
    out shouldBe expectedFields
    batch.schema shouldBe expected.schema
    rows(batch) shouldBe rows(expected)
  }

  /** The shipped group and [[GroupList]] agree, including first-seen order and NaN bits. */
  private def sameFold(
      input: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Unit =
    val (out, batch) = WideGroupList.aggregate(input, fields, keys, measures)
    val expected = GroupList.fold(
      fields,
      keys,
      measures,
      input.flatMap { batch =>
        val used = keys.toSet ++ measures.map(_.source)
        (0 until batch.length).map { row =>
          fields.indices.map { ordinal =>
            if used.contains(ordinal) then WideBatch.cellAt(batch, fields, ordinal, row)
            else Cell.Null
          }.toVector
        }
      },
    )
    batch.length shouldBe expected.length
    val got = (0 until batch.length).map { row =>
      out.indices.map(ordinal => WideBatch.cellAt(batch, out, ordinal, row)).toVector
    }.toVector
    got.zip(expected).foreach { (left, right) =>
      left.zip(right).foreach { (actual, wanted) =>
        (actual, wanted) match
          case (Cell.Float64(one), Cell.Float64(other)) =>
            java.lang.Double.doubleToLongBits(one) shouldBe java.lang.Double.doubleToLongBits(
              other,
            )
          case (Cell.Float32(one), Cell.Float32(other)) =>
            java.lang.Float.floatToIntBits(one) shouldBe java.lang.Float.floatToIntBits(other)
          case _ => actual shouldBe wanted
      }
    }

  private def decimalKey(): (Seq[ColumnBatch], Vector[ColumnField]) =
    val count = 7
    val keys = Int32Column.fromNullable(
      Seq(Some(1), Some(1), Some(1), None, Some(2), Some(2), Some(3)),
    )
    val qty = DecimalColumn.of(
      15,
      2,
      Array(200L, 150L, 0L, 1000L, 10L, 0L, 40L),
      Validity.pack(count, row => row != 2 && row != 5),
      count,
    )
    val columns = Vector[Column](keys, qty)
    val fields = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("q", ColumnKind.Decimal(15, 2)),
    )
    (sliced(columns, count), fields)

  private def decimalAndName(): (Seq[ColumnBatch], Vector[ColumnField]) =
    val count = 7
    val keys = Int32Column.fromNullable(
      Seq(Some(1), Some(1), Some(1), None, Some(2), Some(2), Some(3)),
    )
    val names = DictUtf8Column.fromNullable(
      Seq(Some("a"), Some("a"), Some("a"), Some("a"), None, Some("b"), Some("b")),
    )
    val qty = DecimalColumn.of(
      15,
      2,
      Array(200L, 150L, 0L, 1000L, 10L, 0L, 40L),
      Validity.pack(count, row => row != 2 && row != 5),
      count,
    )
    val fields = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("name", ColumnKind.Utf8),
      ColumnField("q", ColumnKind.Decimal(15, 2)),
    )
    (sliced(Vector(keys, names, qty), count), fields)

  private def sliced(columns: Vector[Column], count: Int): Seq[ColumnBatch] =
    ColumnBatches.slice(new ColumnBatch(columns.map(_.logicalType), columns, count), 3)
