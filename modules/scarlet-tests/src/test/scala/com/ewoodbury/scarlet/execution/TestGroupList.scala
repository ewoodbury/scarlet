package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Key lists and measure lists that the one-key and two-key kernels do not run.
 *
 * Count stays one column. Order is first-seen. The columnar batch and the row fold match.
 */
class TestGroupList extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "four arithmetic keys" should "match the row fold in first-seen order" in {
    val grouped = widthKeys()
    ColumnarPlanner.lower(grouped.plan).map(_.shape) shouldBe Some(
      "WideGroupList(WideCompute(WideCompute(WideCompute(WideCompute(WideCompute(WideCompute(Scan)))))))",
    )
    val rows = both(grouped)
    rows.size shouldBe 200
    val first = rows.lift(0).getOrElse(fail("expected a group"))
    first.cells.take(4) shouldBe Vector(
      Cell.Int32(800),
      Cell.Int32(799),
      Cell.Int32(798),
      Cell.Int32(797),
    )
    first.cells.lift(4) shouldBe Some(Cell.Int64(21L))
  }

  "two keys and two sums" should "skip a null measure and a null key" in {
    val grouped = twoSums()
    ColumnarPlanner.lower(grouped.plan).map(_.shape) shouldBe Some("WideGroupList(Scan)")
    both(grouped).map(_.cells) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(3L), Cell.Int64(9L), Cell.Int64(10L)),
      Vector(Cell.Int32(2), Cell.Int32(11), Cell.Int64(1L), Cell.Int64(7L), Cell.Int64(8L)),
    )
  }

  "ninety sums" should "add the literal on one group" in {
    val grouped = ninety()
    ColumnarPlanner.lower(grouped.plan).map(_.shape).get should startWith("WideGroupList(")
    val row = both(grouped)
    row.size shouldBe 1
    val only = row.lift(0).getOrElse(fail("expected one group"))
    only.cells.lift(0) shouldBe Some(Cell.Int64(ClickBenchSlice.countAll))
    only.cells.lift(1) shouldBe Some(Cell.Int64(ClickBenchSlice.sumWidth))
    only.cells.lift(90) shouldBe Some(
      Cell.Int64(ClickBenchSlice.sumWidth + 89L * ClickBenchSlice.countAll),
    )
    only.cells.size shouldBe 91
  }

  private def widthKeys(): DistCollection[WideRow] =
    val built = DistCollection
      .ofColumns(ClickBenchSlice.scanInputs(), 1)
      .compute(ColumnExpr.Lit(ColumnLiteral.Int32(1)), "one")
      .compute(ColumnExpr.Lit(ColumnLiteral.Int32(2)), "two")
      .compute(ColumnExpr.Lit(ColumnLiteral.Int32(3)), "three")
      .compute(ColumnExpr.Sub(1, 3), "w1")
      .compute(ColumnExpr.Sub(1, 4), "w2")
      .compute(ColumnExpr.Sub(1, 5), "w3")
    built.groupColumns(Vector(1, 6, 7, 8), Vector.empty)

  private def twoSums(): DistCollection[WideRow] =
    DistCollection
      .ofColumns(
        Vector(
          WideInput.nullableInts(
            "k",
            Array(1, 1, 2, 1, 9),
            Array(true, true, true, true, false),
          ),
          WideInput.ints("k2", Array(10, 10, 11, 10, 10)),
          WideInput.ints("a", Array(3, 5, 7, 1, 100)),
          WideInput.nullableInts("b", Array(4, 6, 8, 0, 100), Array(true, true, true, false, true)),
        ),
        1,
      )
      .groupColumns(Vector(0, 1), Vector(Measure.Sum(2), Measure.Sum(3)))

  private def ninety(): DistCollection[WideRow] =
    val built = (0 until 90).foldLeft(ClickBenchSlice.scan()) { (rows, n) =>
      val literal = 3 + 2 * n
      rows
        .compute(ColumnExpr.Lit(ColumnLiteral.Int32(n)), s"n$n")
        .compute(ColumnExpr.Add(1, literal), s"w$n")
    }
    val measures = (0 until 90).toVector.map(n => Measure.Sum(4 + 2 * n))
    built.groupColumns(Vector.empty, measures)

  private def both(planned: DistCollection[WideRow]): List[WideRow] =
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = true))
    val columnar = planned.collect().toList
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val rows = planned.collect().toList
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = true))
    columnar shouldBe rows
    columnar
