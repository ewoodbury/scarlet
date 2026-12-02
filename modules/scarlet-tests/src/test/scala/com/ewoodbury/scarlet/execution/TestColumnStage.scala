package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/** A narrow column stage matches WideRun. Join, group, and sort stay out. */
class TestColumnStage extends AnyFlatSpec with Matchers:

  private val greater = ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(0))

  "a filter and project" should "match WideRun and keep the scan partitions" in {
    val planned = source.filterColumn(0, greater).projectColumns(Vector(0 -> "kept"))
    val (staged, direct) = both(planned)
    staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
    staged.size shouldBe direct.size
  }

  "a compute and limit" should "match WideRun in one partition" in {
    val planned = source.compute(ColumnExpr.Lit(ColumnLiteral.Int32(1)), "one").limitColumns(2, 1)
    val (staged, direct) = both(planned)
    staged.size shouldBe 1
    staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
  }

  "a limit under a filter" should "limit before the filter, matching WideRun" in {
    val planned = source.limitColumns(2, 1).filterColumn(0, greater)
    val (staged, direct) = both(planned)
    staged.map(_.data.toVector) shouldBe direct.map(_.data.toVector)
  }

  "a sort" should "stay on WideRun" in {
    val physical = lowered(source.sortColumn(0, descending = false))
    ColumnStage.run(physical, QueryContext.compatibility) shouldBe None
  }

  private def both(
      planned: DistCollection[WideRow],
  ): (Seq[Partition[WideRow]], Seq[Partition[WideRow]]) =
    val physical = lowered(planned)
    val staged =
      ColumnStage.run(physical, QueryContext.compatibility).getOrElse(fail("did not stage"))
    val direct = WideRun.partitions(physical, QueryContext.compatibility)
    (staged, direct)

  private def lowered(planned: DistCollection[WideRow]): PhysicalOp =
    ColumnarPlanner
      .lower(planned.plan, QueryContext.compatibility)
      .getOrElse(fail("did not lower"))

  private def source: DistCollection[WideRow] =
    DistCollection.ofColumns(Vector(WideInput.ints("n", Array(2, 0, 1, -1, 4))), 2)
