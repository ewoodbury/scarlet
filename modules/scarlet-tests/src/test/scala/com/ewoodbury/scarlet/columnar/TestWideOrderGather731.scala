package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{SortKey, TextRule}

/**
 * The general sort reads each ordered row from the batch that holds it. These checks cover several
 * keys and payload kinds, nulls, ties, an empty batch, one-row batches, and limit and top.
 */
final class TestWideOrderGather731 extends AnyFlatSpec with Matchers:

  private final case class Held(
      id: Int,
      key: Option[Int],
      extra: Option[Long],
      real: Option[Double],
      text: Option[String],
      money: Option[Long],
      flag: Option[Byte],
      blob: Option[Array[Byte]],
      msb: Option[Long],
      lsb: Option[Long],
      day: Option[Int],
      stamp: Option[Long],
      clock: Option[Long],
      small: Option[Float],
  )

  private val rows = Vector(
    Held(
      0,
      Some(2),
      Some(1L),
      Some(1.5),
      Some("b"),
      Some(10L),
      Some(2.toByte),
      Some(Array[Byte](1, 2)),
      Some(5L),
      Some(8L),
      Some(3),
      Some(30L),
      Some(1000L),
      Some(1.5f),
    ),
    Held(
      1,
      Some(2),
      Some(1L),
      Some(0.5),
      Some("a"),
      None,
      Some(0.toByte),
      Some(Array.empty[Byte]),
      Some(5L),
      Some(1L),
      Some(1),
      Some(10L),
      Some(0L),
      Some(0.25f),
    ),
    Held(
      2,
      None,
      Some(-1L),
      None,
      Some("b"),
      Some(10L),
      Some(1.toByte),
      Some(Array[Byte](1)),
      Some(4L),
      Some(4L),
      None,
      Some(20L),
      Some(2000L),
      None,
    ),
    Held(
      3,
      Some(-1),
      None,
      Some(1.5),
      None,
      Some(-3L),
      None,
      None,
      None,
      None,
      Some(9),
      None,
      None,
      Some(-2.0f),
    ),
    Held(
      4,
      Some(2),
      Some(0L),
      Some(-2.0),
      Some(""),
      Some(10L),
      Some(1.toByte),
      Some(Array.empty[Byte]),
      Some(9L),
      Some(9L),
      Some(3),
      Some(30L),
      Some(1000L),
      Some(1.5f),
    ),
    Held(
      5,
      Some(7),
      Some(1L),
      Some(1.5),
      Some("a"),
      Some(4L),
      Some(1.toByte),
      Some(Array[Byte](1, 2, 3)),
      Some(1L),
      Some(2L),
      Some(0),
      Some(0L),
      Some(3L),
      Some(4.0f),
    ),
  )

  private val batch: ColumnBatch =
    val n = rows.length
    val ids = Int32Column.fromNullable(rows.map(row => Some(row.id)))
    val keys = Int32Column.fromNullable(rows.map(_.key))
    val extras = Int64Column.fromNullable(rows.map(_.extra))
    val reals = Float64Column.fromNullable(rows.map(_.real))
    val texts = DictUtf8Column.fromNullable(rows.map(_.text))
    val money =
      DecimalColumn.of(
        10,
        2,
        rows.map(_.money.getOrElse(0L)).toArray,
        packed(_.money.isDefined),
        n,
      )
    val flags = rows.map(_.flag.getOrElse(0.toByte)).toArray
    val flagColumn = BoolColumn.of(flags, packed(_.flag.isDefined), n)
    val blobs = binary(rows.map(_.blob))
    val uuids = UuidColumn.of(
      rows.map(_.msb.getOrElse(0L)).toArray,
      rows.map(_.lsb.getOrElse(0L)).toArray,
      packed(_.msb.isDefined),
      n,
    )
    val days = DateColumn.of(rows.map(_.day.getOrElse(0)).toArray, packed(_.day.isDefined), n)
    val stamps =
      TimestampColumn.of(rows.map(_.stamp.getOrElse(0L)).toArray, packed(_.stamp.isDefined), n)
    val clocks =
      TimeColumn.of(rows.map(_.clock.getOrElse(0L)).toArray, packed(_.clock.isDefined), n)
    val smalls =
      Float32Column.of(rows.map(_.small.getOrElse(0f)).toArray, packed(_.small.isDefined), n)
    val columns = Vector[Column](
      ids,
      keys,
      extras,
      reals,
      texts,
      money,
      flagColumn,
      blobs,
      uuids,
      days,
      stamps,
      clocks,
      smalls,
    )
    new ColumnBatch(columns.map(_.logicalType), columns, n)

  "a multi-batch sort" should "keep nulls last, ties in input order, and every payload" in {
    val parts = withEmpty(ColumnBatches.slice(batch, 2))
    check(parts, Vector(SortKey(1, false)))
    check(parts, Vector(SortKey(1, true)))
    check(parts, Vector(SortKey(1, false), SortKey(2, true)))
    check(parts, Vector(SortKey(4, false)))
    check(parts, Vector(SortKey(3, true), SortKey(5, false)))
    check(parts, Vector(SortKey(9, false)))
  }

  it should "sort one-row batches and a limit or a top of them" in {
    val parts = ColumnBatches.slice(batch, 1)
    val keys = Vector(SortKey(1, false), SortKey(2, false))
    check(parts, keys)
    val sorted = ordered(keys)
    ids(WideOrder.limit(parts, 2, 1)) shouldBe Vector(1, 2)
    ids(WideOrder.top(parts, keys, 3, 2)) shouldBe sorted.take(3).map(_.id)
    ids(WideOrder.top(parts, keys, 0, 1)) shouldBe Vector.empty[Int]
  }

  it should "leave an empty batch empty" in {
    WideOrder.sort(Seq(blank(batch)), Vector(SortKey(1, false))).length shouldBe 0
  }

  it should "order strings from dictionaries that were built separately" in {
    val leftText = DictUtf8Column.fromNullable(Seq(Some("b"), None, Some("a")))
    val rightText = DictUtf8Column.fromNullable(Seq(Some("a"), Some("b"), Some("c")))
    val leftId = Int32Column(Seq(0, 1, 2))
    val rightId = Int32Column(Seq(3, 4, 5))
    val left = new ColumnBatch(
      Vector(leftId.logicalType, leftText.logicalType),
      Vector(leftId, leftText),
      3,
    )
    val right = new ColumnBatch(
      Vector(rightId.logicalType, rightText.logicalType),
      Vector(rightId, rightText),
      3,
    )
    val sorted = WideOrder.sort(Seq(left, right), Vector(SortKey(1, false)))
    ids(sorted) shouldBe Vector(2, 3, 0, 4, 5, 1)
    textAt(sorted, 1) shouldBe Vector(Some("a"), Some("a"), Some("b"), Some("b"), Some("c"), None)
  }

  private def check(parts: Seq[ColumnBatch], keys: Vector[SortKey]): Unit =
    val sorted = WideOrder.sort(parts, keys)
    val expect = ordered(keys)
    withClue(keys) {
      ids(sorted) shouldBe expect.map(_.id)
      (0 until sorted.length).foreach { row =>
        val want = expect.lift(row).getOrElse(fail(s"missing row $row"))
        intAt(sorted, 1, row) shouldBe want.key
        longAt(sorted, 2, row) shouldBe want.extra
        realAt(sorted, 3, row) shouldBe want.real
        textAt(sorted, 4).lift(row) shouldBe Some(want.text)
        decimalAt(sorted, 5, row) shouldBe want.money
        flagAt(sorted, row) shouldBe want.flag.map(bit => if bit != 0 then 1.toByte else 0.toByte)
        blobAt(sorted, row) shouldBe want.blob.map(_.toVector)
        uuidAt(sorted, row) shouldBe want.msb.map(high => (high, want.lsb.getOrElse(0L)))
        dateAt(sorted, row) shouldBe want.day
        longAt(sorted, 10, row) shouldBe want.stamp
        longAt(sorted, 11, row) shouldBe want.clock
        floatAt(sorted, row) shouldBe want.small
      }
    }

  private def ordered(keys: Vector[SortKey]): Vector[Held] =
    rows.sortWith { (left, right) =>
      val cmp = keys.iterator.map(key => compare(left, right, key)).find(_ != 0).getOrElse(0)
      if cmp != 0 then cmp < 0 else left.id < right.id
    }

  private def compare(left: Held, right: Held, key: SortKey): Int = key.ordinal match
    case 1 => optInt(left.key, right.key, key.descending)
    case 2 => optLong(left.extra, right.extra, key.descending)
    case 3 => optDouble(left.real, right.real, key.descending)
    case 4 => optText(left.text, right.text, key.descending)
    case 5 => optLong(left.money, right.money, key.descending)
    case 9 => optInt(left.day, right.day, key.descending)
    case other => fail(s"unexpected key $other")

  private def optInt(left: Option[Int], right: Option[Int], descending: Boolean): Int =
    optLong(left.map(_.toLong), right.map(_.toLong), descending)

  private def optLong(left: Option[Long], right: Option[Long], descending: Boolean): Int =
    (left, right) match
      case (None, None) => 0
      case (None, Some(_)) => 1
      case (Some(_), None) => -1
      case (Some(a), Some(b)) =>
        val raw = java.lang.Long.compare(a, b)
        if descending then -raw else raw

  private def optDouble(left: Option[Double], right: Option[Double], descending: Boolean): Int =
    (left, right) match
      case (None, None) => 0
      case (None, Some(_)) => 1
      case (Some(_), None) => -1
      case (Some(a), Some(b)) =>
        val raw = java.lang.Double.compare(a, b)
        if descending then -raw else raw

  private def optText(left: Option[String], right: Option[String], descending: Boolean): Int =
    (left, right) match
      case (None, None) => 0
      case (None, Some(_)) => 1
      case (Some(_), None) => -1
      case (Some(a), Some(b)) =>
        val raw = TextRule.compare(a, b)
        if descending then -raw else raw

  private def withEmpty(parts: Vector[ColumnBatch]): Vector[ColumnBatch] =
    parts.lift(0) match
      case Some(head) => Vector(head, blank(head)) ++ parts.drop(1)
      case None => parts

  private def blank(sample: ColumnBatch): ColumnBatch =
    val columns = sample.columns.map {
      case _: Int32Column => Int32Column.of(Array.empty[Int], Validity.allValid(0), 0)
      case _: Int64Column => Int64Column.of(Array.empty[Long], Validity.allValid(0), 0)
      case _: Float64Column => Float64Column.of(Array.empty[Double], Validity.allValid(0), 0)
      case _: Float32Column => Float32Column.of(Array.empty[Float], Validity.allValid(0), 0)
      case _: BoolColumn => BoolColumn.of(Array.empty[Byte], Validity.allValid(0), 0)
      case _: DictUtf8Column =>
        DictUtf8Column.of(Array.empty[String], Array.empty[Int], Validity.allValid(0), 0)
      case _: DecimalColumn => DecimalColumn.of(10, 2, Array.empty[Long], Validity.allValid(0), 0)
      case _: DateColumn => DateColumn.of(Array.empty[Int], Validity.allValid(0), 0)
      case _: TimestampColumn => TimestampColumn.of(Array.empty[Long], Validity.allValid(0), 0)
      case _: TimeColumn => TimeColumn.of(Array.empty[Long], Validity.allValid(0), 0)
      case _: BinaryColumn => BinaryColumn.of(Array(0), Array.empty[Byte], Validity.allValid(0), 0)
      case _: UuidColumn =>
        UuidColumn.of(Array.empty[Long], Array.empty[Long], Validity.allValid(0), 0)
      case nested: NestedColumn => NestedColumn.slice(nested, 0, 0)
    }
    new ColumnBatch(sample.schema, columns, 0)

  private def packed(present: Held => Boolean): Validity =
    Validity.pack(rows.length, row => rows.lift(row).exists(present))

  private def binary(blobs: Vector[Option[Array[Byte]]]): BinaryColumn =
    val lengths = blobs.map(blob => blob.map(_.length).getOrElse(0))
    val offsets = lengths.scanLeft(0)(_ + _).toArray
    val total = offsets.lift(blobs.length).getOrElse(0)
    val bytes = new Array[Byte](total)
    blobs.zip(lengths).foldLeft(0) { (write, item) =>
      item match
        case (Some(blob), length) =>
          System.arraycopy(blob, 0, bytes, write, length)
          write + length
        case _ => write
    }
    BinaryColumn.of(offsets, bytes, packed(_.blob.isDefined), blobs.length)

  private def ids(batch: ColumnBatch): Vector[Int] =
    (0 until batch.length).toVector.map { row =>
      intAt(batch, 0, row) match
        case Some(id) => id
        case None => fail(s"null id at $row")
    }

  private def intAt(batch: ColumnBatch, ordinal: Int, row: Int): Option[Int] =
    column(batch, ordinal) match
      case source: Int32Column =>
        if source.isValid(row) then Some(source.values(row)) else None
      case other => fail(s"unexpected $other")

  private def dateAt(batch: ColumnBatch, row: Int): Option[Int] =
    column(batch, 9) match
      case source: DateColumn =>
        if source.isValid(row) then Some(source.values(row)) else None
      case other => fail(s"unexpected $other")

  private def longAt(batch: ColumnBatch, ordinal: Int, row: Int): Option[Long] =
    column(batch, ordinal) match
      case source: Int64Column =>
        if source.isValid(row) then Some(source.values(row)) else None
      case source: TimestampColumn =>
        if source.isValid(row) then Some(source.values(row)) else None
      case source: TimeColumn =>
        if source.isValid(row) then Some(source.values(row)) else None
      case other => fail(s"unexpected $other")

  private def realAt(batch: ColumnBatch, ordinal: Int, row: Int): Option[Double] =
    column(batch, ordinal) match
      case source: Float64Column =>
        if source.isValid(row) then Some(source.values(row)) else None
      case other => fail(s"unexpected $other")

  private def textAt(batch: ColumnBatch, ordinal: Int): Vector[Option[String]] =
    column(batch, ordinal) match
      case source: DictUtf8Column =>
        (0 until batch.length).toVector.map { row =>
          if source.isValid(row) then Some(source.dictionary(source.codes(row))) else None
        }
      case other => fail(s"unexpected $other")

  private def decimalAt(batch: ColumnBatch, ordinal: Int, row: Int): Option[Long] =
    column(batch, ordinal) match
      case source: DecimalColumn =>
        if source.isValid(row) then Some(source.values(row)) else None
      case other => fail(s"unexpected $other")

  private def flagAt(batch: ColumnBatch, row: Int): Option[Byte] =
    column(batch, 6) match
      case source: BoolColumn =>
        if source.isValid(row) then Some(source.values(row)) else None
      case other => fail(s"unexpected $other")

  private def blobAt(batch: ColumnBatch, row: Int): Option[Vector[Byte]] =
    column(batch, 7) match
      case source: BinaryColumn =>
        if source.isValid(row) then Some(source.value(row).toVector) else None
      case other => fail(s"unexpected $other")

  private def uuidAt(batch: ColumnBatch, row: Int): Option[(Long, Long)] =
    column(batch, 8) match
      case source: UuidColumn =>
        if source.isValid(row) then Some((source.msbs(row), source.lssbs(row))) else None
      case other => fail(s"unexpected $other")

  private def floatAt(batch: ColumnBatch, row: Int): Option[Float] =
    column(batch, 12) match
      case source: Float32Column =>
        if source.isValid(row) then Some(source.values(row)) else None
      case other => fail(s"unexpected $other")

  private def column(batch: ColumnBatch, ordinal: Int): Column =
    batch.columns.lift(ordinal).getOrElse(fail(s"column $ordinal missing"))
