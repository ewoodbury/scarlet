package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.Selection
import com.ewoodbury.scarlet.core.Plan

/**
 * Questions a keyed aggregate asks of a projected pair.
 *
 * Count and reduce ask the same questions before they pick a kernel: one key or value slot, a
 * second map under the project, and whether the child is long pairs. The kernel that runs after
 * the peel stays in the arm.
 */
private[execution] object KeyedPeel:

  /** One int key or value. A row step and a second slot are `None`. */
  def oneIntSlot(source: Plan[_], child: PhysicalOp): Option[Selection.Step] =
    PredicatePlan.compile(source, child).flatMap { compiled =>
      PredicatePlan.selectionSteps(compiled) match
        case Some(Vector(step @ Selection.Step.Int32(column, _))) if column == 0 || column == 1 =>
          Some(step)
        case _ => None
    }

  /** One long key or value. A row step and a second slot are `None`. */
  def oneLongSlot(source: Plan[_], child: PhysicalOp): Option[Selection.Step] =
    PredicatePlan.compile(source, child).flatMap { compiled =>
      PredicatePlan.selectionSteps(compiled) match
        case Some(Vector(step @ Selection.Step.Int64(column, _))) if column == 0 || column == 1 =>
          Some(step)
        case _ => None
    }

  /** One string key or int value. A row step and a second slot are `None`. */
  def oneStringSlot(source: Plan[_], child: PhysicalOp): Option[Selection.Step] =
    PredicatePlan.compile(source, child).flatMap { compiled =>
      PredicatePlan.selectionSteps(compiled) match
        case Some(Vector(step @ Selection.Step.Utf8(0, _))) => Some(step)
        case Some(Vector(step @ Selection.Step.Int32(1, _))) => Some(step)
        case _ => None
    }

  /** A second map under the project. Filters between the maps are peeled first. */
  def deeperMap(plan: Plan[_], op: PhysicalOp): Boolean =
    val (underPlan, underOp) = PredicatePlan.childOf(plan, op)
    val planned = underPlan match
      case Plan.MapOp(_, _) | Plan.MapValuesOp(_, _) | Plan.MapIntKeyOp(_, _) |
          Plan.FlatMapOp(_, _) | Plan.FlatMapValuesOp(_, _) | Plan.MapPartitionsOp(_, _) =>
        true
      case _ => false
    val physical = underOp match
      case PhysicalOp.Project(_) | PhysicalOp.MapKey(_) | PhysicalOp.MapValue(_) |
          PhysicalOp.Pipeline(_, _) =>
        true
      case _ => false
    planned || physical

  /** Long pairs, including a project and one slot above that project. */
  def longPairs(op: PhysicalOp): Boolean = op.kind match
    case PhysicalOp.Kind.LongPairs => true
    case _ => false
