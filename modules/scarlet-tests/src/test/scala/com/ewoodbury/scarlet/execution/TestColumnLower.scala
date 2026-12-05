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

  "a three-key sort" should "rebuild the planner shape" in {
    val rows = pair
    val planned = DistCollection(
      WideRel.map(rows.plan)(rel =>
        Rel.Sort(rel, SortKey.fromPairs(Vector((0, false), (1, false), (0, true)))),
      ),
    )
    sameShape(rows, planned)
  }

  private def sameShape(
      root: DistCollection[WideRow],
      planned: DistCollection[WideRow],
  ): Unit =
    val rebuilt = ColumnLower.lower(columnOf(planned), physical(root))
    rebuilt.map(_.shape) shouldBe Some(physical(planned).shape)

  private def sameJoin(
      planned: DistCollection[WideRow],
      left: DistCollection[WideRow],
      right: DistCollection[WideRow],
  ): Unit =
    columnOf(planned) match
      case ColumnOp.Join(_, _, leftKey, rightKey, broadcast, outer) =>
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
      case ColumnOp.Scan(_) | ColumnOp.Filter(_, _, _) | ColumnOp.Project(_, _) |
          ColumnOp.Compute(_, _, _) | ColumnOp.Aggregate(_, _, _) | ColumnOp.Sort(_, _) |
          ColumnOp.Limit(_, _, _) =>
        fail("expected a join")

  private def sameGroup(
      root: DistCollection[WideRow],
      planned: DistCollection[WideRow],
  ): Unit =
    columnOf(planned) match
      case ColumnOp.Aggregate(_, keys, measures) =>
        val fields = WideFields.known(root.plan).getOrElse(fail("source has no schema"))
        val rebuilt = ColumnLower.lowerGroup(physical(root), fields, keys, measures)
        rebuilt.map(_.shape) shouldBe Some(physical(planned).shape)
      case ColumnOp.Scan(_) | ColumnOp.Filter(_, _, _) | ColumnOp.Project(_, _) |
          ColumnOp.Compute(_, _, _) | ColumnOp.Join(_, _, _, _, _, _) | ColumnOp.Sort(_, _) |
          ColumnOp.Limit(_, _, _) =>
        fail("expected a group")

  private def columnOf(planned: DistCollection[WideRow]): ColumnOp =
    val rel = RelOf.fromWide(planned.plan).getOrElse(fail("wide plan did not read"))
    ColumnOf.fromRel(rel)

  private def physical(planned: DistCollection[WideRow]): PhysicalOp =
    ColumnarPlanner
      .lower(planned.plan, QueryContext.compatibility)
      .getOrElse(fail("did not lower"))

  "a smaller decimal key of another scale" should "keep the left key kind" in {
    ExecutionModuleSupport.initialize()
    val left = DistCollection.ofColumns(Vector(WideInput.decimals("k", 4, 2, Array(100L))), 1)
    val right =
      DistCollection.ofColumns(Vector(WideInput.decimals("k", 6, 4, Array(10000L, 20000L))), 1)
    val rows = left.joinColumns(right, 0, 0).collect()
    val kinds = rows.flatMap(row => row.fields.headOption.map(_.kind)).toList.distinct
    val cells = rows.flatMap(row => row.cells.headOption)
    kinds shouldBe List(ColumnKind.Decimal(4, 2))
    cells shouldBe List(Cell.Decimal(4, 2, 100L))
  }

  private def source: DistCollection[WideRow] =
    DistCollection.ofColumns(Vector(WideInput.ints("n", Array(2, 0, 1))), 1)

  private def pair: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.ints("n", Array(2, 0, 1)), WideInput.ints("m", Array(1, 2, 0))),
      1,
    )
