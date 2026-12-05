package com.ewoodbury.scarlet.execution
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.HashJoin
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * Inner join of wide rows on one int or long key.
 *
 * The right side is the build. A null key is dropped. A null payload stays. Hash and broadcast
 * name the same multiset. The plan is not a ledger row. Spill stays off.
 */
class TestWideJoin extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = ScarletConf.get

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

  "a wide int join" should "match across partitions and keep a null payload" in {
    val left = side(
      WideInput.nullableInts("k", Array(1, 1, 0, 2, 2), Array(true, true, false, true, true)),
      WideInput.nullableInts("q", Array(10, 0, 7, 4, 8), Array(true, false, true, true, true)),
    )
    val right = DistCollection.ofColumns(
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
    ColumnarPlanner.lower(hashed.plan).map(_.shape) shouldBe Some("WideHashJoin(Scan,Scan)")
    ColumnarPlanner.lower(broadcast.plan).map(_.shape) shouldBe Some(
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

  it should "count a left divide that is zero only on an unmatched row" in {
    val left = side(WideInput.ints("k", Array(1, 2)), WideInput.ints("d", Array(5, 0)))
    val right = DistCollection.ofColumns(Vector(WideInput.ints("k", Array(1, 1))), 2)
    val divided = left.hashJoinColumns(right, 0, 0).compute(ColumnExpr.Div(0, 1), "q")
    val rows = divided.collect()
    divided.count() shouldBe rows.size.toLong
    rows.size shouldBe 2
  }

  it should "count a left divide by a non-zero literal" in {
    val left = side(WideInput.ints("k", Array(1, 2, 4)), WideInput.ints("d", Array(3, 0, 6)))
    val right = DistCollection.ofColumns(Vector(WideInput.ints("k", Array(1, 4))), 2)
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
    val right = DistCollection.ofColumns(Vector(WideInput.ints("k", Array(1))), 2)
    val divided = left
      .hashJoinColumns(right, 0, 0)
      .compute(ColumnExpr.Lit(ColumnLiteral.Int32(-1)), "neg")
      .compute(ColumnExpr.Div(1, 2), "q")
    divided.count() shouldBe divided.collect().size.toLong
  }

  it should "refuse a divide by zero on a matched left row" in {
    val left = side(WideInput.ints("k", Array(1)), WideInput.ints("d", Array(0)))
    val right = DistCollection.ofColumns(Vector(WideInput.ints("k", Array(1))), 2)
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
    val right = DistCollection.ofColumns(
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
    val right = DistCollection.ofColumns(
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
    ColumnarPlanner.lower(hashed.plan).map(_.shape) shouldBe Some("WideHashLeftJoin(Scan,Scan)")
    ColumnarPlanner.lower(broadcast.plan).map(_.shape) shouldBe Some(
      "WideBroadcastLeftJoin(Scan,Scan)",
    )
    cells(both(hashed)) shouldBe cellsOf(expected)
    cells(both(broadcast)) shouldBe cellsOf(expected)
  }

  it should "keep a string partner invalid when the key misses" in {
    val left = DistCollection.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 3), Array(true, true)),
        WideInput.strings("name", Array("ann", "bob")),
      ),
      1,
    )
    val right = DistCollection.ofColumns(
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
    val right = DistCollection.ofColumns(
      Vector(WideInput.ints("k", Array(1, 1)), WideInput.doubles("x", Array(2.5, 4.5))),
      2,
    )
    val planned =
      left
        .joinColumns(right, 0, 0)
        .filterColumn(1, ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(1)))
    ColumnarPlanner.lower(planned.plan).shouldBeEmpty
    both(planned) shouldBe List.empty[WideRow]
  }

  it should "keep duplicate payload names under a project and a limit" in {
    val joined = overlapping.hashJoinColumns(overlapRight, 0, 0)
    val projected = joined.projectColumns(Vector((0, "k"), (1, "left_v"), (2, "right_v")))
    val limited = joined.limitColumns(1)
    ColumnarPlanner.lower(projected.plan).map(_.shape) shouldBe Some(
      "WideProject(WideHashJoin(Scan,Scan))",
    )
    ColumnarPlanner.lower(limited.plan).map(_.shape) shouldBe Some(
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
    val sorted = DistCollection(
      WideRel.map(joined.plan)(rel =>
        Rel.Sort(rel, SortKey.fromPairs(Vector((0, false), (1, false), (2, false)))),
      ),
    )
    val planned = sorted.filterColumn(0, ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(0)))
    ColumnarPlanner.lower(sorted.plan).map(_.shape) shouldBe Some(
      "WideSort(WideHashJoin(Scan,Scan))",
    )
    ColumnarPlanner.lower(planned.plan).map(_.shape) shouldBe Some(
      "WideFilter0(WideSort(WideHashJoin(Scan,Scan)))",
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
    ColumnarPlanner.lower(joined.plan).shouldBeEmpty
    an[IllegalArgumentException] should be thrownBy joined.collect()
  }

  it should "refuse keys of different kinds" in {
    val left = side(WideInput.ints("k", Array(1)), WideInput.ints("q", Array(1)))
    val right = side(WideInput.longs("k", Array(1L)), WideInput.ints("q", Array(2)))
    val joined = left.joinColumns(right, 0, 0)
    ColumnarPlanner.lower(joined.plan).shouldBeEmpty
    an[IllegalArgumentException] should be thrownBy joined.collect()
  }

  private val overlapFields = Vector(
    ColumnField("k", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
  )

  private def overlapping: DistCollection[WideRow] =
    side(WideInput.ints("k", Array(1, 2)), WideInput.ints("v", Array(10, 20)))

  private def overlapRight: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.ints("k", Array(1, 1)), WideInput.ints("v", Array(7, 8))),
      2,
    )

  private def side(key: WideInput, payload: WideInput): DistCollection[WideRow] =
    DistCollection.ofColumns(Vector(key, payload), 2)

  private def both(planned: DistCollection[WideRow]): List[WideRow] =
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = true))
    val columnar = planned.collect().toList
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val rows = planned.collect().toList
    cells(columnar) shouldBe cells(rows)
    columnar

  private def cells(rows: Seq[WideRow]): List[Vector[Cell]] =
    rows.map(_.cells).toList.sortBy(_.toString)

  private def cellsOf(rows: List[Vector[Cell]]): List[Vector[Cell]] =
    rows.sortBy(_.toString)
