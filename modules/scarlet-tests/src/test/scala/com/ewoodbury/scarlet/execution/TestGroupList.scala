package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{
  ColumnExpr,
  ColumnLiteral,
  EngineConfig,
  Measure,
  WideInput,
}
import com.ewoodbury.scarlet.execution.SuiteFixtures.*

/**
 * Key lists and measure lists that the one-key and two-key kernels do not run.
 *
 * Count stays one column. Values match the row fold. Hit-path collect order is not a contract:
 * output is one partition per shuffle bucket, first-seen only within a bucket.
 */
class TestGroupList extends AnyFlatSpec with Matchers with ColumnarExecLifecycle:

  "four arithmetic keys" should "match the row fold" in {
    val grouped = widthKeys()
    /* 74: the build now runs Optimize, and the nested computes fold into one; the rows are the
     * same. */
    PhysicalPlanner.lower(grouped.plan).map(_.shape) shouldBe Some(
      "WideGroupList(WideCompute(Scan))",
    )
    val rows = both(grouped)
    rows.size shouldBe 200
    cells(rows) should contain(
      Vector(
        Cell.Int32(800),
        Cell.Int32(799),
        Cell.Int32(798),
        Cell.Int32(797),
        Cell.Int64(21L),
      ),
    )
  }

  "two keys and two sums" should "skip a null measure and keep a null key" in {
    val grouped = twoSums()
    PhysicalPlanner.lower(grouped.plan).map(_.shape) shouldBe Some("WideGroupList(Scan)")
    cells(both(grouped)) shouldBe cellsOf(
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(3L), Cell.Int64(9L), Cell.Int64(10L)),
        Vector(Cell.Int32(2), Cell.Int32(11), Cell.Int64(1L), Cell.Int64(7L), Cell.Int64(8L)),
        Vector(Cell.Null, Cell.Int32(10), Cell.Int64(1L), Cell.Int64(100L), Cell.Int64(100L)),
      ),
    )
  }

  "min and max of an int" should "omit the sum the pair kernel would emit" in {
    val grouped = DatasetPlans
      .ofColumns(
        Vector(
          WideInput.ints("k", Array(2, 1, 2)),
          WideInput.ints("v", Array(5, 9, 3)),
        ),
        1,
      )
      .groupColumns(Vector(0), Vector(Measure.Min(1), Measure.Max(1)))
    PhysicalPlanner.lower(grouped.plan).map(_.shape) shouldBe Some("WideGroupList(Scan)")
    cells(both(grouped)) shouldBe cellsOf(
      List(
        Vector(Cell.Int32(2), Cell.Int64(2L), Cell.Int32(3), Cell.Int32(5)),
        Vector(Cell.Int32(1), Cell.Int64(1L), Cell.Int32(9), Cell.Int32(9)),
      ),
    )
  }

  "min, max, and a second min" should "group two int measures" in {
    val grouped = DatasetPlans
      .ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 1)),
          WideInput.ints("a", Array(4, 2)),
          WideInput.ints("b", Array(9, 3)),
        ),
        1,
      )
      .groupColumns(Vector(0), Vector(Measure.Min(1), Measure.Max(1), Measure.Min(2)))
    both(grouped).map(_.cells) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(2L), Cell.Int32(2), Cell.Int32(4), Cell.Int32(3)),
    )
  }

  "two float sums" should "keep min and max of the first measure" in {
    val grouped = DatasetPlans
      .ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 1)),
          WideInput.doubles("a", Array(1.5, 2.5)),
          WideInput.doubles("b", Array(10.0, 0.5)),
        ),
        1,
      )
      .groupColumns(
        Vector(0),
        Vector(Measure.Sum(1), Measure.Min(1), Measure.Max(1), Measure.Sum(2)),
      )
    both(grouped).map(_.cells) shouldBe List(
      Vector(
        Cell.Int32(1),
        Cell.Int64(2L),
        Cell.Float64(4.0),
        Cell.Float64(1.5),
        Cell.Float64(2.5),
        Cell.Float64(10.5),
      ),
    )
  }

  "a sum beside a bool" should "ignore the column the group does not read" in {
    val grouped = DatasetPlans
      .ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 1, 2)),
          WideInput.bools("flag", Array(true, false, true)),
          WideInput.ints("v", Array(3, 4, 5)),
        ),
        1,
      )
      .groupColumns(Vector(0), Vector(Measure.Sum(2)))
    PhysicalPlanner.lower(grouped.plan).map(_.shape) shouldBe Some("WideGroupList(Scan)")
    cells(both(grouped)) shouldBe cellsOf(
      List(
        Vector(Cell.Int32(1), Cell.Int64(2L), Cell.Int64(7L)),
        Vector(Cell.Int32(2), Cell.Int64(1L), Cell.Int64(5L)),
      ),
    )
  }

  "ninety sums" should "add the literal on one group" in {
    val grouped = ninety()
    PhysicalPlanner.lower(grouped.plan).map(_.shape).get should startWith("WideGroupList(")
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

  private def widthKeys(): Dataset[Row] =
    val built = DatasetPlans
      .ofColumns(ClickBenchSlice.scanInputs(), 1)
      .compute(ColumnExpr.Lit(ColumnLiteral.Int32(1)), "one")
      .compute(ColumnExpr.Lit(ColumnLiteral.Int32(2)), "two")
      .compute(ColumnExpr.Lit(ColumnLiteral.Int32(3)), "three")
      .compute(ColumnExpr.Sub(1, 3), "w1")
      .compute(ColumnExpr.Sub(1, 4), "w2")
      .compute(ColumnExpr.Sub(1, 5), "w3")
    built.groupColumns(Vector(1, 6, 7, 8), Vector.empty[Measure])

  private def twoSums(): Dataset[Row] =
    DatasetPlans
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

  private def ninety(): Dataset[Row] =
    val built = (0 until 90).foldLeft(ClickBenchSlice.scan()) { (rows, n) =>
      val literal = 3 + 2 * n
      rows
        .compute(ColumnExpr.Lit(ColumnLiteral.Int32(n)), s"n$n")
        .compute(ColumnExpr.Add(1, literal), s"w$n")
    }
    val measures = (0 until 90).toVector.map(n => Measure.Sum(4 + 2 * n))
    built.groupColumns(Vector.empty[Int], measures)

  private def both(planned: Dataset[Row]): List[Row] =
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
    val columnar = planned.collect().toList
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    val rows = planned.collect().toList
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
    cells(columnar) shouldBe cells(rows)
    columnar
