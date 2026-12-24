package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.HashJoin
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.execution.SuiteFixtures.*
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * Inner join of wide rows on one int or long key.
 *
 * The right side is the build. A null key is dropped. A null payload stays. Hash and broadcast
 * name the same multiset. The plan is not a ledger row. Spill stays off.
 */
class TestWideJoin extends AnyFlatSpec with Matchers with WideSuiteSupport:

  "a wide int join" should "match across partitions and keep a null payload" in {
    val left = side(
      WideInput.nullableInts("k", Array(1, 1, 0, 2, 2), Array(true, true, false, true, true)),
      WideInput.nullableInts("q", Array(10, 0, 7, 4, 8), Array(true, false, true, true, true)),
    )
    val right = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(2, 2, 1, 1)),
        WideInput.nullableLongs("p", Array(5L, 0L, 100L, 7L), Array(true, false, true, true)),
      ),
      2,
    )
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(100L)),
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(7L)),
      Vector(Cell.Int32(1), Cell.Null, Cell.Int64(100L)),
      Vector(Cell.Int32(1), Cell.Null, Cell.Int64(7L)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Int64(5L)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Null),
      Vector(Cell.Int32(2), Cell.Int32(8), Cell.Int64(5L)),
      Vector(Cell.Int32(2), Cell.Int32(8), Cell.Null),
    )
    val fields = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("q", ColumnKind.Int32),
      ColumnField("p", ColumnKind.Int64),
    )
    val hashed = left.hashJoinColumns(right, 0, 0)
    val broadcast = left.broadcastJoinColumns(right, 0, 0)
    PhysicalPlanner.lower(hashed.plan).map(_.shape) shouldBe Some("WideHashJoin(Scan,Scan)")
    PhysicalPlanner.lower(broadcast.plan).map(_.shape) shouldBe Some(
      "WideBroadcastJoin(Scan,Scan)",
    )
    hashed.count() shouldBe expected.size.toLong
    broadcast.count() shouldBe expected.size.toLong
    HashJoin.resetKernelCallsForTest()
    val hashRows = both(hashed)
    HashJoin.kernelCallsForTest should be > 0
    hashRows.map(_.fields).distinct shouldBe List(fields)
    cells(hashRows) shouldBe cellsOf(expected)
    cells(both(broadcast)) shouldBe cellsOf(expected)
  }

  it should "scatter a contiguous key run and a later gap" in {
    val leftKeys = Array(4, 4, 4, 4, 4, 9, 9)
    val leftPayload = Array(1, 2, 3, 4, 5, 8, 9)
    val rightKeys = Array(4, 9, 4)
    val rightPayload = Array(10, 20, 30)
    val left = side(WideInput.ints("k", leftKeys), WideInput.ints("q", leftPayload))
    val right = DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", rightKeys), WideInput.ints("p", rightPayload)),
      2,
    )
    val expected = leftKeys.indices.toList.flatMap { leftRow =>
      rightKeys.indices.toList.flatMap { rightRow =>
        if leftKeys(leftRow) == rightKeys(rightRow) then
          List(
            Vector(
              Cell.Int32(leftKeys(leftRow)),
              Cell.Int32(leftPayload(leftRow)),
              Cell.Int32(rightPayload(rightRow)),
            ),
          )
        else Nil
      }
    }
    val joined = left.hashJoinColumns(right, 0, 0)
    joined.count() shouldBe expected.size.toLong
    cells(both(joined)) shouldBe cellsOf(expected)
  }

  it should "count a left divide that is zero only on an unmatched row" in {
    val left = side(WideInput.ints("k", Array(1, 2)), WideInput.ints("d", Array(5, 0)))
    val right = DatasetPlans.ofColumns(Vector(WideInput.ints("k", Array(1, 1))), 2)
    val divided = left.hashJoinColumns(right, 0, 0).compute(ColumnExpr.Div(0, 1), "q")
    val rows = divided.collect()
    divided.count() shouldBe rows.size.toLong
    rows.size shouldBe 2
  }

  it should "count a left divide by a non-zero literal" in {
    val left = side(WideInput.ints("k", Array(1, 2, 4)), WideInput.ints("d", Array(3, 0, 6)))
    val right = DatasetPlans.ofColumns(Vector(WideInput.ints("k", Array(1, 4))), 2)
    val divided = left
      .hashJoinColumns(right, 0, 0)
      .compute(ColumnExpr.Lit(ColumnLiteral.Int32(3)), "three")
      .compute(ColumnExpr.Div(0, 2), "q")
    divided.count() shouldBe divided.collect().size.toLong
  }

  it should "count a min-value divide by negative one when that row misses" in {
    val left = side(
      WideInput.ints("k", Array(1, 2)),
      WideInput.ints("d", Array(4, Int.MinValue)),
    )
    val right = DatasetPlans.ofColumns(Vector(WideInput.ints("k", Array(1))), 2)
    val divided = left
      .hashJoinColumns(right, 0, 0)
      .compute(ColumnExpr.Lit(ColumnLiteral.Int32(-1)), "neg")
      .compute(ColumnExpr.Div(1, 2), "q")
    divided.count() shouldBe divided.collect().size.toLong
  }

  it should "refuse a divide by zero on a matched left row" in {
    val left = side(WideInput.ints("k", Array(1)), WideInput.ints("d", Array(0)))
    val right = DatasetPlans.ofColumns(Vector(WideInput.ints("k", Array(1))), 2)
    val divided = left.hashJoinColumns(right, 0, 0).compute(ColumnExpr.Div(0, 1), "q")
    an[IllegalArgumentException] should be thrownBy divided.collect()
    an[IllegalArgumentException] should be thrownBy divided.count()
  }

  it should "join a long key the same way" in {
    val left = side(
      WideInput
        .nullableLongs("k", Array(1L, 1L, 0L, 2L, 2L), Array(true, true, false, true, true)),
      WideInput.nullableInts("q", Array(10, 0, 7, 4, 8), Array(true, false, true, true, true)),
    )
    val right = DatasetPlans.ofColumns(
      Vector(
        WideInput.longs("k", Array(2L, 2L, 1L, 1L)),
        WideInput.nullableLongs("p", Array(5L, 0L, 100L, 7L), Array(true, false, true, true)),
      ),
      2,
    )
    val expected = List(
      Vector(Cell.Int64(1L), Cell.Int32(10), Cell.Int64(100L)),
      Vector(Cell.Int64(1L), Cell.Int32(10), Cell.Int64(7L)),
      Vector(Cell.Int64(1L), Cell.Null, Cell.Int64(100L)),
      Vector(Cell.Int64(1L), Cell.Null, Cell.Int64(7L)),
      Vector(Cell.Int64(2L), Cell.Int32(4), Cell.Int64(5L)),
      Vector(Cell.Int64(2L), Cell.Int32(4), Cell.Null),
      Vector(Cell.Int64(2L), Cell.Int32(8), Cell.Int64(5L)),
      Vector(Cell.Int64(2L), Cell.Int32(8), Cell.Null),
    )
    cells(both(left.joinColumns(right, 0, 0))) shouldBe cellsOf(expected)
    cells(both(left.broadcastJoinColumns(right, 0, 0))) shouldBe cellsOf(expected)
  }

  "a wide left join" should "keep an unmatched row and a stored zero" in {
    val left = side(
      WideInput.nullableInts("k", Array(1, 0, 2, 3), Array(true, false, true, true)),
      WideInput.nullableLongs("q", Array(0L, 9L, 4L, 8L), Array(true, true, true, true)),
    )
    val right = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 1, 0), Array(true, true, false)),
        WideInput.nullableLongs("p", Array(5L, 0L, 7L), Array(true, false, true)),
      ),
      2,
    )
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(0L), Cell.Int64(5L)),
      Vector(Cell.Int32(1), Cell.Int64(0L), Cell.Null),
      Vector(Cell.Int32(2), Cell.Int64(4L), Cell.Null),
      Vector(Cell.Int32(3), Cell.Int64(8L), Cell.Null),
    )
    val hashed = left.hashLeftJoinColumns(right, 0, 0)
    val broadcast = left.broadcastLeftJoinColumns(right, 0, 0)
    PhysicalPlanner.lower(hashed.plan).map(_.shape) shouldBe Some("WideHashLeftJoin(Scan,Scan)")
    PhysicalPlanner.lower(broadcast.plan).map(_.shape) shouldBe Some(
      "WideBroadcastLeftJoin(Scan,Scan)",
    )
    cells(both(hashed)) shouldBe cellsOf(expected)
    cells(both(broadcast)) shouldBe cellsOf(expected)
  }

  "a wide long join" should "carry decimal payloads with nulls, duplicates, and a miss" in {
    val left = side(
      WideInput.nullableLongs(
        "k",
        Array(1L, 1L, 0L, 2L, 2L, 3L),
        Array(true, true, false, true, true, true),
      ),
      WideInput.nullableDecimals(
        "d",
        10,
        2,
        Array(125L, 0L, 75L, 250L, 0L, 900L),
        Array(true, false, true, true, false, true),
      ),
    )
    val right = DatasetPlans.ofColumns(
      Vector(
        WideInput.longs("k", Array(2L, 2L, 1L, 1L)),
        WideInput.nullableDecimals(
          "r",
          12,
          3,
          Array(5000L, 0L, 1000L, 2500L),
          Array(true, false, true, true),
        ),
      ),
      2,
    )
    val innerExpected = List(
      Vector(Cell.Int64(1L), Cell.Decimal(10, 2, 125L), Cell.Decimal(12, 3, 1000L)),
      Vector(Cell.Int64(1L), Cell.Decimal(10, 2, 125L), Cell.Decimal(12, 3, 2500L)),
      Vector(Cell.Int64(1L), Cell.Null, Cell.Decimal(12, 3, 1000L)),
      Vector(Cell.Int64(1L), Cell.Null, Cell.Decimal(12, 3, 2500L)),
      Vector(Cell.Int64(2L), Cell.Decimal(10, 2, 250L), Cell.Decimal(12, 3, 5000L)),
      Vector(Cell.Int64(2L), Cell.Decimal(10, 2, 250L), Cell.Null),
      Vector(Cell.Int64(2L), Cell.Null, Cell.Decimal(12, 3, 5000L)),
      Vector(Cell.Int64(2L), Cell.Null, Cell.Null),
    )
    cells(both(left.hashJoinColumns(right, 0, 0))) shouldBe cellsOf(innerExpected)
    cells(both(left.broadcastJoinColumns(right, 0, 0))) shouldBe cellsOf(innerExpected)
    val outerExpected = List(
      Vector(Cell.Int64(1L), Cell.Decimal(10, 2, 125L), Cell.Decimal(12, 3, 1000L)),
      Vector(Cell.Int64(1L), Cell.Decimal(10, 2, 125L), Cell.Decimal(12, 3, 2500L)),
      Vector(Cell.Int64(1L), Cell.Null, Cell.Decimal(12, 3, 1000L)),
      Vector(Cell.Int64(1L), Cell.Null, Cell.Decimal(12, 3, 2500L)),
      Vector(Cell.Int64(2L), Cell.Decimal(10, 2, 250L), Cell.Decimal(12, 3, 5000L)),
      Vector(Cell.Int64(2L), Cell.Decimal(10, 2, 250L), Cell.Null),
      Vector(Cell.Int64(2L), Cell.Null, Cell.Decimal(12, 3, 5000L)),
      Vector(Cell.Int64(2L), Cell.Null, Cell.Null),
      Vector(Cell.Int64(3L), Cell.Decimal(10, 2, 900L), Cell.Null),
    )
    cells(both(left.hashLeftJoinColumns(right, 0, 0))) shouldBe cellsOf(outerExpected)
    cells(both(left.broadcastLeftJoinColumns(right, 0, 0))) shouldBe cellsOf(outerExpected)
  }

  it should "gather nullable payload columns of every kind across duplicate and null keys" in {
    val p = Array(true, false, true, true)
    val left = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableLongs("k", Array(1L, 1L, 2L, 3L), Array(true, true, true, false)),
        WideInput.nullableInts("i32", Array(10, 0, 20, 30), p),
        WideInput.nullableLongs("i64", Array(100L, 0L, 200L, 300L), p),
        WideInput.nullableDoubles("f64", Array(1.5, 0.0, 2.5, 3.5), p),
        WideInput.nullableFloats("f32", Array(1.5f, 0.0f, 2.5f, 3.5f), p),
        WideInput.nullableBools("b", Array(true, false, true, false), p),
        WideInput.nullableStrings("s", Array("a", "", "c", "d"), p),
        WideInput.nullableDecimals("d", 10, 2, Array(125L, 0L, 250L, 375L), p),
        WideInput.nullableDates("day", Array(19701, 0, 19703, 19704), p),
        WideInput.nullableTimestamps("ts", Array(1000L, 0L, 3000L, 4000L), p),
        WideInput.nullableTimes("tm", Array(100L, 0L, 300L, 400L), p),
        WideInput.nullableBinaries(
          "bin",
          Array(
            BinaryBytes(Array[Byte](1)),
            BinaryBytes.empty,
            BinaryBytes(Array[Byte](3)),
            BinaryBytes(Array[Byte](4)),
          ),
          p,
        ),
        WideInput.nullableUuids("u", Array(1L, 0L, 3L, 4L), Array(10L, 0L, 30L, 40L), p),
      ),
      4,
    )
    val right = DatasetPlans.ofColumns(
      Vector(
        WideInput.longs("k", Array(2L, 1L, 1L)),
        WideInput.nullableDecimals("rd", 10, 2, Array(900L, 800L, 0L), Array(true, true, false)),
        WideInput.nullableStrings("rs", Array("x", "y", "z"), Array(true, true, false)),
      ),
      2,
    )
    val hashed = cells(both(left.hashJoinColumns(right, 0, 0)))
    val broadcast = cells(both(left.broadcastJoinColumns(right, 0, 0)))
    hashed shouldBe broadcast
    hashed.length shouldBe 5
    hashed.foreach(_.length shouldBe 15)
    hashed.flatMap(_.headOption) shouldBe List(
      Cell.Int64(1L),
      Cell.Int64(1L),
      Cell.Int64(1L),
      Cell.Int64(1L),
      Cell.Int64(2L),
    )
    val presentLeft = Vector(
      Cell.Int64(1L),
      Cell.Int32(10),
      Cell.Int64(100L),
      Cell.Float64(1.5),
      Cell.Float32(1.5f),
      Cell.Bool(true),
      Cell.Utf8("a"),
      Cell.Decimal(10, 2, 125L),
      Cell.Date(19701),
      Cell.Timestamp(1000L),
      Cell.Time(100L),
      Cell.Binary(BinaryBytes(Array[Byte](1))),
      Cell.Uuid(1L, 10L),
    )
    val nullLeft = Vector(Cell.Int64(1L)) ++ Vector.fill(12)(Cell.Null)
    val key2Row = Vector(
      Cell.Int64(2L),
      Cell.Int32(20),
      Cell.Int64(200L),
      Cell.Float64(2.5),
      Cell.Float32(2.5f),
      Cell.Bool(true),
      Cell.Utf8("c"),
      Cell.Decimal(10, 2, 250L),
      Cell.Date(19703),
      Cell.Timestamp(3000L),
      Cell.Time(300L),
      Cell.Binary(BinaryBytes(Array[Byte](3))),
      Cell.Uuid(3L, 30L),
    )
    val expected = List(
      presentLeft :+ Cell.Null :+ Cell.Null,
      presentLeft :+ Cell.Decimal(10, 2, 800L) :+ Cell.Utf8("y"),
      nullLeft :+ Cell.Null :+ Cell.Null,
      nullLeft :+ Cell.Decimal(10, 2, 800L) :+ Cell.Utf8("y"),
      key2Row :+ Cell.Decimal(10, 2, 900L) :+ Cell.Utf8("x"),
    ).sortBy(_.toString)
    hashed shouldBe expected
  }

  it should "keep empty sides empty or unmatched on int and long keys" in {
    val emptyIntLeft =
      side(WideInput.ints("k", Array.emptyIntArray), WideInput.ints("d", Array.emptyIntArray))
    val intRight = side(WideInput.ints("k", Array(1)), WideInput.ints("r", Array(9)))
    cells(both(emptyIntLeft.hashJoinColumns(intRight, 0, 0))) shouldBe List.empty[Vector[Cell]]
    cells(both(emptyIntLeft.hashLeftJoinColumns(intRight, 0, 0))) shouldBe List.empty[Vector[Cell]]
    val intLeft = side(WideInput.ints("k", Array(1)), WideInput.ints("d", Array(4)))
    cells(both(intLeft.hashLeftJoinColumns(emptyIntLeft, 0, 0))) shouldBe cellsOf(
      List(Vector(Cell.Int32(1), Cell.Int32(4), Cell.Null)),
    )
    val emptyLongLeft = side(
      WideInput.longs("k", Array.emptyLongArray),
      WideInput.decimals("d", 10, 2, Array.emptyLongArray),
    )
    val longRight =
      side(WideInput.longs("k", Array(1L)), WideInput.decimals("r", 10, 2, Array(9L)))
    cells(both(emptyLongLeft.hashJoinColumns(longRight, 0, 0))) shouldBe List.empty[Vector[Cell]]
    cells(both(emptyLongLeft.broadcastJoinColumns(longRight, 0, 0))) shouldBe List
      .empty[Vector[Cell]]
    cells(both(emptyLongLeft.hashLeftJoinColumns(longRight, 0, 0))) shouldBe List
      .empty[Vector[Cell]]
    val longLeft = side(WideInput.longs("k", Array(1L)), WideInput.decimals("d", 10, 2, Array(4L)))
    cells(both(longLeft.hashJoinColumns(emptyLongLeft, 0, 0))) shouldBe List.empty[Vector[Cell]]
    cells(both(longLeft.broadcastLeftJoinColumns(emptyLongLeft, 0, 0))) shouldBe cellsOf(
      List(Vector(Cell.Int64(1L), Cell.Decimal(10, 2, 4L), Cell.Null)),
    )
  }

  it should "keep a string partner invalid when the key misses" in {
    val left = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 3), Array(true, true)),
        WideInput.strings("name", Array("ann", "bob")),
      ),
      1,
    )
    val right = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1)),
        WideInput.strings("note", Array("aa", "bb")),
      ),
      1,
    )
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("ann"), Cell.Utf8("aa")),
      Vector(Cell.Int32(1), Cell.Utf8("ann"), Cell.Utf8("bb")),
      Vector(Cell.Int32(3), Cell.Utf8("bob"), Cell.Null),
    )
    cells(both(left.hashLeftJoinColumns(right, 0, 0))) shouldBe cellsOf(expected)
    cells(both(left.broadcastLeftJoinColumns(right, 0, 0))) shouldBe cellsOf(expected)
  }

  it should "keep duplicate payload names under a closed-set miss filter" in {
    val left = side(WideInput.ints("k", Array(1, 2)), WideInput.doubles("x", Array(1.5, 3.5)))
    val right = DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1, 1)), WideInput.doubles("x", Array(2.5, 4.5))),
      2,
    )
    val planned =
      left
        .joinColumns(right, 0, 0)
        .filterColumn(1, ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(1)))
    PhysicalPlanner.lower(planned.plan).shouldBeEmpty
    both(planned) shouldBe List.empty[Row]
  }

  it should "keep duplicate payload names under a project and a limit" in {
    val joined = overlapping.hashJoinColumns(overlapRight, 0, 0)
    val projected = joined.projectColumns(Vector((0, "k"), (1, "left_v"), (2, "right_v")))
    val limited = joined.limitColumns(1)
    PhysicalPlanner.lower(projected.plan).map(_.shape) shouldBe Some(
      "WideProject(WideHashJoin(Scan,Scan))",
    )
    PhysicalPlanner.lower(limited.plan).map(_.shape) shouldBe Some(
      "WideLimit(WideHashJoin(Scan,Scan))",
    )
    cells(both(projected)) shouldBe cellsOf(
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(7)),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(8)),
      ),
    )
    both(limited).size shouldBe 1
  }

  it should "lower a three-key sort of a duplicate-name join under a parent filter" in {
    val joined = overlapping.hashJoinColumns(overlapRight, 0, 0)
    val sorted = DatasetPlans(
      WideRel.map(joined.plan)(rel =>
        Rel.Sort(rel, SortKey.fromPairs(Vector((0, false), (1, false), (2, false)))),
      ),
    )
    val planned = sorted.filterColumn(0, ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(0)))
    PhysicalPlanner.lower(sorted.plan).map(_.shape) shouldBe Some(
      "WideSort(WideHashJoin(Scan,Scan))",
    )
    // 74: the build now runs Optimize, which pushes the filter below the sort and into the join
    // side; the rows below are the same.
    PhysicalPlanner.lower(planned.plan).map(_.shape) shouldBe Some(
      "WideSort(WideHashJoin(WideFilter0(Scan),Scan))",
    )
    val rows = both(planned)
    rows.map(_.fields).distinct shouldBe List(overlapFields)
    cells(rows) shouldBe cellsOf(
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(7)),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(8)),
      ),
    )
  }

  it should "refuse a string key" in {
    val left = side(WideInput.strings("k", Array("a")), WideInput.ints("q", Array(1)))
    val right = side(WideInput.strings("k", Array("a")), WideInput.ints("q", Array(2)))
    val joined = left.joinColumns(right, 0, 0)
    PhysicalPlanner.lower(joined.plan).shouldBeEmpty
    an[IllegalArgumentException] should be thrownBy joined.collect()
  }

  it should "refuse keys of different kinds" in {
    val left = side(WideInput.ints("k", Array(1)), WideInput.ints("q", Array(1)))
    val right = side(WideInput.longs("k", Array(1L)), WideInput.ints("q", Array(2)))
    val joined = left.joinColumns(right, 0, 0)
    PhysicalPlanner.lower(joined.plan).shouldBeEmpty
    an[IllegalArgumentException] should be thrownBy joined.collect()
  }

  it should "scatter duplicate dense keys and distinct string dictionaries across batches" in {
    val left = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 1, 2, 1)),
        WideInput.nullableStrings(
          "s",
          Array("a", "b", "", "d", "e"),
          Array(true, true, false, true, true),
        ),
      ),
      2,
    )
    val right = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 2, 1)),
        WideInput.strings("t", Array("p", "q", "r", "s")),
      ),
      3,
    )
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("a"), Cell.Utf8("s")),
      Vector(Cell.Int32(1), Cell.Utf8("a"), Cell.Utf8("p")),
      Vector(Cell.Int32(1), Cell.Null, Cell.Utf8("s")),
      Vector(Cell.Int32(1), Cell.Null, Cell.Utf8("p")),
      Vector(Cell.Int32(1), Cell.Utf8("e"), Cell.Utf8("s")),
      Vector(Cell.Int32(1), Cell.Utf8("e"), Cell.Utf8("p")),
      Vector(Cell.Int32(2), Cell.Utf8("b"), Cell.Utf8("r")),
      Vector(Cell.Int32(2), Cell.Utf8("b"), Cell.Utf8("q")),
      Vector(Cell.Int32(2), Cell.Utf8("d"), Cell.Utf8("r")),
      Vector(Cell.Int32(2), Cell.Utf8("d"), Cell.Utf8("q")),
    )
    cells(both(left.hashJoinColumns(right, 0, 0))) shouldBe cellsOf(expected)
  }

  private val overlapFields = Vector(
    ColumnField("k", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
  )

  private def overlapping: Dataset[Row] =
    side(WideInput.ints("k", Array(1, 2)), WideInput.ints("v", Array(10, 20)))

  private def overlapRight: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1, 1)), WideInput.ints("v", Array(7, 8))),
      2,
    )

  private def side(key: WideInput, payload: WideInput): Dataset[Row] =
    DatasetPlans.ofColumns(Vector(key, payload), 2)
