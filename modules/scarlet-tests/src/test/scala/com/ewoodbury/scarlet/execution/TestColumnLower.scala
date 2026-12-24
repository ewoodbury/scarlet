package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Rel, RelOf, WideFields, WideInput}

/** A wide join and group rebuild the physical nodes the planner already emits. */
class TestColumnLower extends AnyFlatSpec with Matchers:

  "an inner join" should "rebuild the planner shape" in {
    val right = pair
    sameJoin(source.joinColumns(right, 0, 0), source, right)
    sameJoin(source.hashJoinColumns(right, 0, 0), source, right)
    sameJoin(source.broadcastJoinColumns(right, 0, 0), source, right)
  }

  "a left join" should "rebuild the planner shape" in {
    val right = pair
    sameJoin(source.leftJoinColumns(right, 0, 0), source, right)
    sameJoin(source.hashLeftJoinColumns(right, 0, 0), source, right)
    sameJoin(source.broadcastLeftJoinColumns(right, 0, 0), source, right)
  }

  "a one-key group" should "rebuild the planner shape" in {
    val rows = pair
    sameGroup(rows, rows.groupColumns(0, 1))
  }

  "a two-key group" should "rebuild the planner shape" in {
    val rows = pair
    sameGroup(rows, rows.groupColumns(0, 1, 1))
  }

  private def sameJoin(
      planned: Dataset[Row],
      left: Dataset[Row],
      right: Dataset[Row],
  ): Unit =
    columnOf(planned) match
      case Rel.Join(_, _, leftKey, rightKey, broadcast, outer, _, _) =>
        val rebuilt =
          ColumnLower.lowerJoin(
            physical(left),
            physical(right),
            leftKey,
            rightKey,
            broadcast,
            outer,
          )
        rebuilt.shape shouldBe physical(planned).shape
      case _ => fail("expected a join")

  private def sameGroup(
      root: Dataset[Row],
      planned: Dataset[Row],
  ): Unit =
    columnOf(planned) match
      case Rel.Aggregate(_, keys, measures, None) =>
        val fields = WideFields.known(root.plan).getOrElse(fail("source has no schema"))
        val rebuilt = ColumnLower.lowerGroup(physical(root), fields, keys, measures)
        rebuilt.map(_.shape) shouldBe Some(physical(planned).shape)
      case _ => fail("expected a group")

  private def columnOf(planned: Dataset[Row]): Rel =
    RelOf.fromWide(planned.plan).getOrElse(fail("wide plan did not read"))

  private def physical(planned: Dataset[Row]): PhysicalOp =
    PhysicalPlanner
      .lower(planned.plan, QueryContext.compatibility)
      .getOrElse(fail("did not lower"))

  "a smaller decimal key of another scale" should "keep the left key kind" in {
    ExecutionModuleSupport.initialize()
    val left = DatasetPlans.ofColumns(Vector(WideInput.decimals("k", 4, 2, Array(100L))), 1)
    val right =
      DatasetPlans.ofColumns(Vector(WideInput.decimals("k", 6, 4, Array(10000L, 20000L))), 1)
    val rows = left.joinColumns(right, 0, 0).collect()
    val kinds = rows.flatMap(row => row.fields.headOption.map(_.kind)).toList.distinct
    val cells = rows.flatMap(row => row.cells.headOption)
    kinds shouldBe List(ColumnKind.Decimal(4, 2))
    cells shouldBe List(Cell.Decimal(4, 2, 100L))
  }

  private def source: Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.ints("n", Array(2, 0, 1))), 1)

  private def pair: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.ints("n", Array(2, 0, 1)), WideInput.ints("m", Array(1, 2, 0))),
      1,
    )
