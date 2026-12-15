package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*

/**
 * The primitive fast path for one int key with sum or present measures over int or long columns:
 * the same fields, first-seen order, and null semantics as the list fold. A null key drops the
 * row; a null measure counts but is skipped; a sum that saw nothing is null; present counts
 * non-null values and is never null; long sums wrap. Every other shape stays on the fold.
 */
final class TestIntKeyGroupList extends AnyFlatSpec with Matchers:

  private def cellOf(value: Cell): Option[Long] = value match
    case Cell.Null => None
    case Cell.Int32(number) => Some(number.toLong)
    case Cell.Int64(number) => Some(number)
    case other => fail(s"unexpected cell $other")

  private def columnCell(column: Column, row: Int): Option[Long] =
    if (!column.isValid(row)) then None
    else
      column match
        case ints: Int32Column => Some(ints.values(row).toLong)
        case longs: Int64Column => Some(longs.values(row))
        case other => fail(s"unexpected column $other")

  private def batchRows(batch: ColumnBatch): Vector[Vector[Option[Long]]] =
    (0 until batch.length).map(row => batch.columns.toVector.map(columnCell(_, row))).toVector

  private def foldRows(
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      rows: Vector[Vector[Cell]],
  ): Vector[Vector[Option[Long]]] =
    GroupList.fold(fields, keys, measures, rows).map(_.map(cellOf))

  /** One input row: an int key, then one value per measure source column. */
  private final case class Plan(key: Option[Int], values: Vector[Option[Long]])

  /**
   * A fixture over `plan`: one field per column, the fold rows, and one batch. `longSource` says
   * whether each measure source column stores longs or ints.
   */
  private def fixture(
      plan: Vector[Plan],
      longSource: Vector[Boolean],
  ): (Vector[ColumnField], Vector[Vector[Cell]], Seq[ColumnBatch]) =
    val longFlags = longSource.toArray
    val fields = ColumnField("k", ColumnKind.Int32) +: longSource.indices.toVector.map { ordinal =>
      val kind = if longFlags(ordinal) then ColumnKind.Int64 else ColumnKind.Int32
      ColumnField(s"v$ordinal", kind)
    }
    val rows = plan.map { row =>
      val keyCells = row.key match
        case Some(key) => Vector[Cell](Cell.Int32(key))
        case None => Vector[Cell](Cell.Null)
      keyCells ++ row.values.zip(longSource).map { (value, long) =>
        value match
          case Some(number) if long => Cell.Int64(number)
          case Some(number) => Cell.Int32(number.toInt)
          case None => Cell.Null
      }
    }
    val keyColumn = Int32Column.fromNullable(plan.map(_.key))
    val sources = longSource.indices.toVector.map { ordinal =>
      val values = plan.flatMap(row => row.values.lift(ordinal))
      if longFlags(ordinal) then Int64Column.fromNullable(values)
      else Int32Column.fromNullable(values.map(_.map(_.toInt)))
    }
    val columns = keyColumn +: sources
    val batch = new ColumnBatch(columns.map(_.logicalType), columns, plan.size)
    (fields, rows, Seq(batch))

  "the int key fast path" should "take one int key with sum or present measures" in {
    val (fields, _, batches) =
      fixture(Vector(Plan(Some(1), Vector(Some(5L), Some(6L)))), Vector(false, true))
    val lists = Vector(
      Vector.empty[Measure],
      Vector(Measure.Sum(1)),
      Vector(Measure.Sum(2)),
      Vector(Measure.Sum(1), Measure.Sum(2)),
      Vector(Measure.Sum(1), Measure.Present(1)),
      Vector(Measure.Present(2)),
      Vector(Measure.Sum(1), Measure.Sum(1)),
    )
    lists.foreach { measures =>
      IntKeyGroupList.aggregate(batches, fields, Vector(0), measures).isDefined shouldBe true
    }
  }

  it should "decline every shape outside one int key with sum or present measures" in {
    val intFields = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("a", ColumnKind.Int32),
      ColumnField("b", ColumnKind.Int64),
      ColumnField("f", ColumnKind.Float64),
      ColumnField("d", ColumnKind.Decimal(10, 2)),
    )
    val longKey = Vector(ColumnField("k", ColumnKind.Int64)) ++ intFields.drop(1)
    val textKey = Vector(ColumnField("k", ColumnKind.Utf8)) ++ intFields.drop(1)
    Seq(
      (Vector(0, 1), Vector(Measure.Sum(1)), intFields),
      (Vector.empty[Int], Vector(Measure.Sum(1)), intFields),
      (Vector(0), Vector(Measure.Sum(1)), longKey),
      (Vector(0), Vector(Measure.Sum(1)), textKey),
      (Vector(0), Vector(Measure.Min(1)), intFields),
      (Vector(0), Vector(Measure.Max(1)), intFields),
      (Vector(0), Vector(Measure.Distinct(1)), intFields),
      (Vector(0), Vector(Measure.Sum(3)), intFields),
      (Vector(0), Vector(Measure.Sum(4)), intFields),
    ).foreach { (keys, measures, fields) =>
      IntKeyGroupList.aggregate(Seq.empty, fields, keys, measures).isEmpty shouldBe true
    }
  }

  it should "drop a null key, count a null measure, and leave an all-null sum null" in {
    val plan = Vector(
      Plan(Some(1), Vector(Some(5L))),
      Plan(Some(1), Vector(None)),
      Plan(None, Vector(Some(7L))),
      Plan(Some(2), Vector(None)),
      Plan(Some(2), Vector(None)),
    )
    val measures = Vector(Measure.Sum(1))
    val (fields, rows, batches) = fixture(plan, Vector(false))
    IntKeyGroupList.aggregate(batches, fields, Vector(0), measures).isDefined shouldBe true
    val (out, batch) = WideGroupList.aggregate(batches, fields, Vector(0), measures)
    out shouldBe Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("count", ColumnKind.Int64),
      ColumnField("sum", ColumnKind.Int64),
    )
    batchRows(batch) shouldBe Vector(
      Vector(Some(1L), Some(2L), Some(5L)),
      Vector(Some(2L), Some(2L), None),
    )
    batchRows(batch) shouldBe foldRows(fields, Vector(0), measures, rows)
  }

  it should "count rows per key with no measures, dropping null keys" in {
    val plan = Vector(
      Plan(Some(1), Vector(None)),
      Plan(None, Vector(None)),
      Plan(Some(1), Vector(None)),
      Plan(Some(2), Vector(None)),
    )
    val measures = Vector.empty[Measure]
    val (fields, rows, batches) = fixture(plan, Vector(false))
    val (out, batch) = WideGroupList.aggregate(batches, fields, Vector(0), measures)
    out shouldBe Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("count", ColumnKind.Int64),
    )
    batchRows(batch) shouldBe Vector(
      Vector(Some(1L), Some(2L)),
      Vector(Some(2L), Some(1L)),
    )
    batchRows(batch) shouldBe foldRows(fields, Vector(0), measures, rows)
  }

  it should "sum the key column when a measure names the key" in {
    val plan = Vector(
      Plan(Some(1), Vector.empty),
      Plan(Some(2), Vector.empty),
      Plan(Some(1), Vector.empty),
      Plan(None, Vector.empty),
    )
    val measures = Vector(Measure.Sum(0), Measure.Present(0))
    val (fields, rows, batches) = fixture(plan, Vector.empty)
    IntKeyGroupList.aggregate(batches, fields, Vector(0), measures).isDefined shouldBe true
    val (_, batch) = WideGroupList.aggregate(batches, fields, Vector(0), measures)
    // A valid key is never null, so its sum and present see every row of the group.
    batchRows(batch) shouldBe Vector(
      Vector(Some(1L), Some(2L), Some(2L), Some(2L)),
      Vector(Some(2L), Some(1L), Some(2L), Some(1L)),
    )
    batchRows(batch) shouldBe foldRows(fields, Vector(0), measures, rows)
  }

  it should "count present as non-null values, zero when every value is null, never null" in {
    val plan = Vector(
      Plan(Some(1), Vector(Some(5L))),
      Plan(Some(1), Vector(None)),
      Plan(Some(1), Vector(Some(7L))),
      Plan(Some(2), Vector(None)),
      Plan(Some(2), Vector(None)),
    )
    val measures = Vector(Measure.Present(1))
    val (fields, rows, batches) = fixture(plan, Vector(false))
    val (_, batch) = WideGroupList.aggregate(batches, fields, Vector(0), measures)
    batchRows(batch) shouldBe Vector(
      Vector(Some(1L), Some(3L), Some(2L)),
      Vector(Some(2L), Some(2L), Some(0L)),
    )
    batchRows(batch) shouldBe foldRows(fields, Vector(0), measures, rows)
  }

  it should "give no groups for empty input or when every key is null" in {
    val measures = Vector(Measure.Sum(1))
    val (fields, _, _) = fixture(Vector(Plan(Some(1), Vector(Some(5L)))), Vector(false))
    val (_, emptyRows, emptyBatches) = fixture(Vector.empty, Vector(false))
    emptyRows shouldBe Vector.empty[Vector[Cell]]
    Seq(Seq.empty[ColumnBatch], emptyBatches).foreach { input =>
      val (_, batch) = WideGroupList.aggregate(input, fields, Vector(0), measures)
      batch.length shouldBe 0
      batchRows(batch) shouldBe Vector.empty[Vector[Option[Long]]]
    }
    batchRows(WideGroupList.aggregate(Seq.empty, fields, Vector(0), measures)._2) shouldBe
      foldRows(fields, Vector(0), measures, Vector.empty)
    val allNull = fixture(
      Vector(Plan(None, Vector(Some(1L))), Plan(None, Vector(None))),
      Vector(false),
    )
    val (_, nullBatch) = WideGroupList.aggregate(allNull._3, allNull._1, Vector(0), measures)
    nullBatch.length shouldBe 0
    batchRows(nullBatch) shouldBe foldRows(allNull._1, Vector(0), measures, allNull._2)
  }

  it should "keep first-seen order through negative keys, collisions, and growth" in {
    val (first, second) = collidingPair()
    val random = new scala.util.Random(11L)
    val arrival = Vector(
      first,
      second,
      0,
      Int.MaxValue,
      -1,
      Int.MinValue,
      first,
      5,
      -5,
      1023,
      -1024,
      7,
      7,
    )
    val keys = random.shuffle(arrival ++ (1000 until 1800))
    val plan = keys.map(key => Plan(Some(key), Vector(Some(key.toLong * 3L))))
    val measures = Vector(Measure.Sum(1))
    val (fields, rows, batches) = fixture(plan, Vector(false))
    val sliced = batches.headOption.getOrElse(fail("fixture produced no batch"))
    val (_, batch) =
      WideGroupList.aggregate(ColumnBatches.slice(sliced, 137), fields, Vector(0), measures)
    batch.length should be > 800
    batchRows(batch).map(row => row.lift(0).flatten) shouldBe keys.distinct.map(key =>
      Some(key.toLong),
    )
    batchRows(batch) shouldBe foldRows(fields, Vector(0), measures, rows)
  }

  it should "wrap a long sum exactly as the fold does" in {
    val plan = Vector(
      Plan(Some(1), Vector(Some(Long.MaxValue))),
      Plan(Some(1), Vector(Some(Long.MaxValue))),
      Plan(Some(1), Vector(Some(Long.MaxValue))),
      Plan(Some(2), Vector(Some(Long.MinValue))),
      Plan(Some(2), Vector(Some(-1L))),
      Plan(Some(3), Vector(Some(Int.MaxValue.toLong))),
      Plan(Some(3), Vector(Some(Int.MaxValue.toLong))),
      Plan(Some(3), Vector(Some(Int.MaxValue.toLong))),
    )
    val measures = Vector(Measure.Sum(1))
    val (fields, rows, batches) = fixture(plan, Vector(true))
    val (_, batch) = WideGroupList.aggregate(batches, fields, Vector(0), measures)
    // 3 * Long.MaxValue wraps to Long.MaxValue - 2; Long.MinValue + -1 wraps to Long.MaxValue;
    // 3 * Int.MaxValue widens to long without wrapping.
    batchRows(batch) shouldBe Vector(
      Vector(Some(1L), Some(3L), Some(Long.MaxValue - 2L)),
      Vector(Some(2L), Some(2L), Some(Long.MaxValue)),
      Vector(Some(3L), Some(3L), Some(6442450941L)),
    )
    batchRows(batch) shouldBe foldRows(fields, Vector(0), measures, rows)
  }

  it should "match the fold on random inputs with nulls, in the same order" in {
    val random = new scala.util.Random(20261214L)
    (0 until 12).foreach { _ =>
      val rowCount = 30 + random.nextInt(170)
      val sourceCount = 1 + random.nextInt(3)
      val longSource = Vector.fill(sourceCount)(random.nextBoolean())
      val longFlags = longSource.toArray
      val plan = Vector.fill(rowCount) {
        Plan(
          if random.nextInt(6) == 0 then None
          else
            Some(random.nextInt(5) match
              case 0 => Int.MinValue
              case 1 => Int.MaxValue
              case 2 => -random.nextInt(3000)
              case _ => random.nextInt(2001) - 1000)
          ,
          Vector.tabulate(sourceCount) { ordinal =>
            if random.nextInt(3) == 0 then None
            else if !longFlags(ordinal) then Some((random.nextInt(2001) - 1000).toLong)
            else
              Some(random.nextInt(6) match
                case 0 => Long.MaxValue - random.nextInt(1000)
                case 1 => Long.MinValue + random.nextInt(1000)
                case _ => random.nextLong() % 100000L)
          },
        )
      }
      val measures = Vector.fill(1 + random.nextInt(3)) {
        if random.nextBoolean() then Measure.Sum(1 + random.nextInt(sourceCount))
        else Measure.Present(1 + random.nextInt(sourceCount))
      }
      val (fields, rows, single) = fixture(plan, longSource)
      val whole = single.headOption.getOrElse(fail("fixture produced no batch"))
      val batches = ColumnBatches.slice(whole, 1 + random.nextInt(97))
      val keys = Vector(0)
      IntKeyGroupList.aggregate(batches, fields, keys, measures).isDefined shouldBe true
      val (out, batch) = WideGroupList.aggregate(batches, fields, keys, measures)
      out shouldBe GroupShape.output(fields, keys, measures).get
      batchRows(batch) shouldBe foldRows(fields, keys, measures, rows)
    }
  }

  it should "leave min, max, distinct, two keys, and a float sum on the fold unchanged" in {
    val plan = Vector(
      Plan(Some(1), Vector(Some(4L))),
      Plan(Some(2), Vector(Some(-2L))),
      Plan(Some(1), Vector(Some(7L))),
      Plan(None, Vector(Some(3L))),
    )
    val (fields, rows, batches) = fixture(plan, Vector(false))
    Seq(
      Vector(Measure.Min(1)),
      Vector(Measure.Max(1)),
      Vector(Measure.Distinct(1)),
    ).foreach { measures =>
      IntKeyGroupList.aggregate(batches, fields, Vector(0), measures).isEmpty shouldBe true
      val (_, batch) = WideGroupList.aggregate(batches, fields, Vector(0), measures)
      batchRows(batch) shouldBe foldRows(fields, Vector(0), measures, rows)
    }
    val floatKeys = Int32Column.fromNullable(Seq(Some(1), Some(2), Some(1)))
    val floats = Float64Column.fromNullable(Seq(Some(1.5), None, Some(2.5)))
    val floatColumns = Vector[Column](floatKeys, floats)
    val floatBatch = new ColumnBatch(floatColumns.map(_.logicalType), floatColumns, 3)
    val floatFields =
      Vector(ColumnField("k", ColumnKind.Int32), ColumnField("f", ColumnKind.Float64))
    val floatMeasures = Vector(Measure.Sum(1))
    IntKeyGroupList
      .aggregate(Seq(floatBatch), floatFields, Vector(0), floatMeasures)
      .isEmpty shouldBe true
    val (floatOutFields, floatOut) =
      WideGroupList.aggregate(Seq(floatBatch), floatFields, Vector(0), floatMeasures)
    floatOutFields shouldBe Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("count", ColumnKind.Int64),
      ColumnField("sum", ColumnKind.Float64),
    )
    floatOut.columns.lift(0) match
      case Some(out: Int32Column) => out.values.toVector shouldBe Vector(1, 2)
      case other => fail(s"unexpected $other")
    floatOut.columns.lift(1) match
      case Some(out: Int64Column) => out.values.toVector shouldBe Vector(2L, 1L)
      case other => fail(s"unexpected $other")
    floatOut.columns.lift(2) match
      case Some(out: Float64Column) =>
        out.values.toVector shouldBe Vector(4.0, 0.0)
        out.isValid(0) shouldBe true
        out.isValid(1) shouldBe false
      case other => fail(s"unexpected $other")
    val firstKey = Int32Column.fromNullable(Seq(Some(1), Some(2), Some(1)))
    val secondKey = Int32Column.fromNullable(Seq(Some(9), Some(8), Some(9)))
    val pairValue = Int32Column.fromNullable(Seq(Some(4), Some(5), None))
    val twoColumns = Vector[Column](firstKey, secondKey, pairValue)
    val twoBatch = new ColumnBatch(twoColumns.map(_.logicalType), twoColumns, 3)
    val twoFields = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("j", ColumnKind.Int32),
      ColumnField("v", ColumnKind.Int32),
    )
    val twoMeasures = Vector(Measure.Sum(2))
    IntKeyGroupList
      .aggregate(Seq(twoBatch), twoFields, Vector(0, 1), twoMeasures)
      .isEmpty shouldBe true
    val (_, twoOut) = WideGroupList.aggregate(Seq(twoBatch), twoFields, Vector(0, 1), twoMeasures)
    twoOut.length shouldBe 2
    twoOut.columns.lift(0) match
      case Some(out: Int32Column) => out.values.toVector shouldBe Vector(1, 2)
      case other => fail(s"unexpected $other")
    twoOut.columns.lift(3) match
      case Some(out: Int64Column) => out.values.toVector shouldBe Vector(4L, 5L)
      case other => fail(s"unexpected $other")
  }

  /** Two distinct keys that probe the same initial table slot under the table's hash. */
  private def collidingPair(): (Int, Int) =
    def probe(key: Int): Int =
      val mixed = key * 0x9e3779b9
      (mixed ^ (mixed >>> 16)) & 1023
    (0 until 4096).toList
      .groupMap(probe)(identity)
      .collectFirst { case (_, members) if members.size >= 2 => members.take(2) }
      .get match
      case left :: right :: _ => (left, right)
      case other => fail(s"expected two colliding keys, got $other")
