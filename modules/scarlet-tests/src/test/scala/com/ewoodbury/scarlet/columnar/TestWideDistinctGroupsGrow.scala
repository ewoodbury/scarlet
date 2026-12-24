package com.ewoodbury.scarlet.columnar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * `WideDistinct.Groups.grow` rehashes the per-group distinct sets once the group table passes 70%
 * of its 16-slot capacity. The current tests keep every distinct under that capacity, so the
 * rehash never runs. Coverage-gap survey, 2026-12-12.
 */
final class TestWideDistinctGroupsGrow extends AnyFlatSpec with Matchers:

  private val groups = 100

  // One hundred groups pass the grow points at the 12th, 23rd, 45th, and 90th group. Each group
  // sees three distinct values plus one duplicate; group 7 also sees both Int extremes, group 13
  // a null distinct value that must not count, and group 0 is re-observed after every rehash.
  private def numericInput: Seq[(Int, Option[Int])] =
    val core: Seq[(Int, Option[Int])] = (0 until groups).flatMap { g =>
      Seq(
        (g, Some(g * 10)),
        (g, Some(g * 10 + 1)),
        (g, Some(g * 10 + 2)),
        (g, Some(g * 10)),
      )
    }
    // Group 7 also sees both Int extremes; group 13 sees a null distinct value that must not
    // count. Order after the core rows does not change any group's distinct set.
    val special: Seq[(Int, Option[Int])] =
      Seq(
        (7, Some(Int.MinValue)),
        (7, Some(Int.MaxValue)),
        (13, None),
      )
    (core ++ special) :+ (0, Some(0))

  private def expectedCounts: Map[Int, Long] =
    (0 until groups).map(g => g -> (if g == 7 then 5L else 3L)).toMap ++ Map(500 -> 0L)

  private val groupedKeys: Seq[Int] = (0 until groups) ++ Seq(50, 500)

  private def countsOf(batch: ColumnBatch): Vector[Long] =
    batch.columns.lift(1) match
      case Some(column: Int64Column) => column.values.toVector
      case other => fail(s"attach published $other")

  private def expected: Vector[Long] = groupedKeys.map(g => expectedCounts(g)).toVector

  "WideDistinct.attach" should "keep numeric group counts across rehashes" in {
    val rows = numericInput
    val input = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32),
      Vector(
        Int32Column.of(rows.map(_._1).toArray, Validity.allValid(rows.length), rows.length),
        Int32Column.fromNullable(rows.map(_._2)),
      ),
      rows.length,
    )
    val grouped = new ColumnBatch(
      Vector(LogicalType.Int32),
      Vector(
        Int32Column.of(
          groupedKeys.toArray,
          Validity.allValid(groupedKeys.length),
          groupedKeys.length,
        ),
      ),
      groupedKeys.length,
    )
    val fields = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("d", ColumnKind.Int32),
    )

    val out = WideDistinct.attach(grouped, Seq(input), fields, key = 0, key2 = None, distinct = 1)

    countsOf(out) shouldBe expected
  }

  it should "keep long group counts with null keys, null values, and empty input" in {
    val keyValues = Array(1L, 1L, 2L, 2L, 0L, 3L)
    val keyPresent = Array(true, true, true, true, false, true)
    val distinctValues = Array(10L, 10L, 20L, 0L, 5L, 0L)
    val distinctPresent = Array(true, true, true, false, true, false)
    val input = new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64),
      Vector(
        Int64Column.fromNullable(
          keyValues.indices.map(index =>
            if keyPresent(index) then Some(keyValues(index)) else None,
          ),
        ),
        Int64Column.fromNullable(
          distinctValues.indices.map(index =>
            if distinctPresent(index) then Some(distinctValues(index)) else None,
          ),
        ),
      ),
      keyValues.length,
    )
    val grouped = new ColumnBatch(
      Vector(LogicalType.Int64),
      Vector(Int64Column.of(Array(1L, 2L, 3L, 4L), Validity.allValid(4), 4)),
      4,
    )
    val fields = Vector(
      ColumnField("k", ColumnKind.Int64),
      ColumnField("d", ColumnKind.Int64),
    )
    val out = WideDistinct.attach(grouped, Seq(input), fields, key = 0, key2 = None, distinct = 1)
    countsOf(out) shouldBe Vector(1L, 1L, 0L, 0L)
    val empty = new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64),
      Vector(
        Int64Column.of(Array.emptyLongArray, Validity.allValid(0), 0),
        Int64Column.of(Array.emptyLongArray, Validity.allValid(0), 0),
      ),
      0,
    )
    val emptyOut =
      WideDistinct.attach(grouped, Seq(empty), fields, key = 0, key2 = None, distinct = 1)
    countsOf(emptyOut) shouldBe Vector(0L, 0L, 0L, 0L)
  }

  it should "keep text group counts across the same rehashes" in {
    val rows: Seq[(String, Option[String])] = numericInput.map { case (key, value) =>
      (s"group-$key", value.map(number => s"value-$number"))
    }
    val input = new ColumnBatch(
      Vector(LogicalType.Utf8Dict, LogicalType.Utf8Dict),
      Vector(
        DictUtf8Column.fromIterable(rows.map(_._1)),
        DictUtf8Column.fromNullable(rows.map(_._2)),
      ),
      rows.length,
    )
    val grouped = new ColumnBatch(
      Vector(LogicalType.Utf8Dict),
      Vector(DictUtf8Column.fromIterable(groupedKeys.map(g => s"group-$g"))),
      groupedKeys.length,
    )
    val fields = Vector(
      ColumnField("k", ColumnKind.Utf8),
      ColumnField("d", ColumnKind.Utf8),
    )

    val out = WideDistinct.attach(grouped, Seq(input), fields, key = 0, key2 = None, distinct = 1)

    countsOf(out) shouldBe expected
  }

  "DistinctKernel.LongSet" should "count zero and Long.MinValue across grows" in {
    val set = new DistinctKernel.LongSet(4)
    val values = Vector(0L, Long.MinValue, 0L, 1L, Long.MinValue, 2L, -1L, Long.MaxValue) ++
      (3L to 40L)
    values.foldLeft(Set.empty[Long]) { (seen, value) =>
      set.add(value) shouldBe !seen.contains(value)
      seen + value
    }
    set.add(0L) shouldBe false
    set.add(Long.MinValue) shouldBe false
    set.count shouldBe values.distinct.size.toLong
  }

  it should "ignore duplicates when a grow is due" in {
    val set = new DistinctKernel.LongSet(4)
    set.add(11L) shouldBe true
    set.add(22L) shouldBe true
    set.add(33L) shouldBe true
    set.add(22L) shouldBe false
    set.add(22L) shouldBe false
    set.add(44L) shouldBe true
    set.add(44L) shouldBe false
    set.count shouldBe 4L
  }
