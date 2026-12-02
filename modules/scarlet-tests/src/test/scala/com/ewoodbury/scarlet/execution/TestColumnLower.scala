package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/** A column filter, project, and limit rebuild the physical nodes the planner already emits. */
class TestColumnLower extends AnyFlatSpec with Matchers:

  private val greater = ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(0))

  "a wide filter" should "rebuild the planner shape" in {
    val planned = source.filterColumn(0, greater)
    sameShape(source, planned)
  }

  "a wide project and limit" should "rebuild the planner shape" in {
    val planned = source.projectColumns(Vector(0 -> "n")).limitColumns(1, 1)
    sameShape(source, planned)
  }

  "a one-key sort" should "rebuild the planner shape" in {
    sameShape(source, source.sortColumn(0, descending = true))
  }

  "a two-key sort" should "rebuild the planner shape" in {
    val rows = pair
    sameShape(rows, rows.sortColumn(0, descending = false, Some(1)))
  }

  "a three-key sort" should "stay out of this step" in {
    val rows = pair
    val planned = DistCollection(
      Plan.WideSortOp(rows.plan, SortKey.fromPairs(Vector((0, false), (1, false), (0, true)))),
    )
    ColumnLower.lower(columnOf(planned), physical(rows)) shouldBe Option.empty[PhysicalOp]
  }

  private def sameShape(
      root: DistCollection[WideRow],
      planned: DistCollection[WideRow],
  ): Unit =
    val rebuilt = ColumnLower.lower(columnOf(planned), physical(root))
    rebuilt.map(_.shape) shouldBe Some(physical(planned).shape)

  private def columnOf(planned: DistCollection[WideRow]): ColumnOp =
    val rel = RelOf.fromWide(planned.plan).getOrElse(fail("wide plan did not read"))
    ColumnOf.fromRel(rel)

  private def physical(planned: DistCollection[WideRow]): PhysicalOp =
    ColumnarPlanner
      .lower(planned.plan, QueryContext.compatibility)
      .getOrElse(fail("did not lower"))

  private def source: DistCollection[WideRow] =
    DistCollection.ofColumns(Vector(WideInput.ints("n", Array(2, 0, 1))), 1)

  private def pair: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.ints("n", Array(2, 0, 1)), WideInput.ints("m", Array(1, 2, 0))),
      1,
    )
