package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Column API windows store a wide child as [[Rel.Window]] of that rel. A typed child is
 * [[Rel.Window]] of [[Rel.ElemScan]], with the child plan as the source.
 */
class TestWindow extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(original.copy(columnarExecution = true, threadPoolSize = 1))

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(original)
    ()

  "windowColumns" should "store a wide scan as Rel.Window and number the rows" in {
    val windowed = numbered(ids(Array(1, 1, 2)))
    windowed.plan match
      case Plan.RelOp(
            Rel.Window(Rel.Scan(_, _), Vector(), Vector(SortKey(0, false)), calls, _),
            _,
          ) =>
        calls.map(_.fn) shouldBe Vector(WindowFn.RowNumber)
      case other => fail(s"expected Rel.Window, got $other")
    numbers(windowed) shouldBe Seq((1, 1L), (1, 2L), (2, 3L))
    val shape = ColumnarPlanner.lower(windowed.plan).map(_.shape).getOrElse("none")
    shape should include("WideWindow")
  }

  it should "number the same rows when columnar execution is off" in {
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    numbers(numbered(ids(Array(1, 1, 2)))) shouldBe Seq((1, 1L), (1, 2L), (2, 3L))
  }

  it should "return no rows for an empty window when columnar execution is off" in {
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    numbers(numbered(ids(Array.empty[Int]))) shouldBe Seq.empty[(Int, Long)]
  }

  it should "store a window over a wide distinct as Rel.Window" in {
    val distinct = ids(Array(1, 1, 2)).distinct()
    distinct.plan match
      case Plan.RelOp(Rel.Distinct(Rel.Scan(_, _), None), _) => ()
      case other => fail(s"expected a wide distinct, got $other")
    val windowed = numbered(distinct)
    windowed.plan match
      case Plan.RelOp(Rel.Window(Rel.Distinct(_, None), _, _, _, _), _) => ()
      case other => fail(s"expected Rel.Window of a wide distinct, got $other")
    numbers(windowed) shouldBe Seq((1, 1L), (2, 2L))
  }

  it should "store a window over a wide union as Rel.Window" in {
    val union = ids(Array(1, 2)).union(ids(Array(2, 3)))
    union.plan match
      case Plan.RelOp(Rel.Union(Rel.Scan(_, _), Rel.Scan(_, _), None), _) => ()
      case other => fail(s"expected a wide union, got $other")
    val windowed = numbered(union)
    windowed.plan match
      case Plan.RelOp(Rel.Window(Rel.Union(_, _, None), _, _, _, _), _) => ()
      case other => fail(s"expected Rel.Window of a wide union, got $other")
    numbers(windowed) shouldBe Seq((1, 1L), (2, 2L), (2, 3L), (3, 4L))
  }

  it should "keep a window over a typed distinct on Rel.Window" in {
    val rows = ids(Array(1, 1, 2))
    val typed = DistCollection(
      Plan.RelOp[WideRow](
        Rel.Distinct(Rel.ElemScan(), Some(DistinctKind.Element)),
        Vector(rows.plan),
      ),
    )
    val windowed = numbered(typed)
    windowed.plan match
      case Plan.RelOp(Rel.Window(Rel.ElemScan(_), _, _, _, _), Vector(source)) =>
        source shouldBe typed.plan
      case other => fail(s"expected Rel.Window of an element scan, got $other")
    numbers(windowed) shouldBe Seq((1, 1L), (2, 2L))
  }

  private def ids(values: Array[Int]): DistCollection[WideRow] =
    DistCollection.ofColumns(Vector(WideInput.ints("k", values)), 1)

  private def numbered(rows: DistCollection[WideRow]): DistCollection[WideRow] =
    rows.windowColumns(
      Vector.empty,
      Vector(SortKey(0, false)),
      Vector(WindowCall(WindowFn.RowNumber, "rn")),
    )

  private def numbers(rows: DistCollection[WideRow]): Seq[(Int, Long)] =
    rows
      .collect()
      .map { row =>
        (row.cells.lift(0), row.cells.lift(1)) match
          case (Some(Cell.Int32(k)), Some(Cell.Int64(rn))) => (k, rn)
          case other => fail(s"expected an int and a row number, got $other")
      }
      .toVector
      .sortBy((k, rn) => (rn, k))
