package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import com.ewoodbury.scarlet.columnar.ColumnKernel
import com.ewoodbury.scarlet.core.{ColumnPick, Plan, Rel}

/**
 * Count an element chain without writing it.
 *
 * An int or long chain is one [[PhysicalOp.Pipeline]] over an int scan, `keys`, `values`, or
 * `mapValues(...).values` (ints), or a long scan. The count reads that base once and runs
 * [[ElementSum.countLonger]] or [[ElementSum.countLongs]]; a map-only chain keeps null slots. A
 * string scan under only dictionary literal filters counts codes from the intersected mask. Any
 * other shape counts the finished batches.
 */
private[execution] object TrailingProject:

  def count(plan: Plan[_], op: PhysicalOp): Option[Long] = op match
    case PhysicalOp.Pipeline(child, steps) =>
      val base = ColumnarPlanner.below(plan, steps.size)
      if aligned(base, child) then
        Some(ColumnarPlanner.foldInterpreted(base, child)(ElementSum.countLonger(_, steps)))
      else if longAligned(base, child) then
        Some(ColumnarPlanner.foldInterpreted(base, child)(ElementSum.countLongs(_, steps)))
      else None
    case _ => countLiteralStrings(plan, op)

  /**
   * String scan under only dictionary literal filters. The groups are
   * [[PredicatePlan.literalGroups]] for that same step count; any other filter or a map is `None`.
   */
  private def countLiteralStrings(plan: Plan[_], op: PhysicalOp): Option[Long] =
    literalBase(op, 0).flatMap { (baseOp, depth) =>
      val (basePlan, steps) = ColumnarPlanner.elementSteps(plan, Int.MaxValue)
      val groups = PredicatePlan.compile(plan, op).flatMap { compiled =>
        if compiled.atoms.length == depth then PredicatePlan.literalGroups(compiled) else None
      }
      groups.filter(_ => depth == steps.length && stringAligned(basePlan)).map { found =>
        ColumnarPlanner.foldWholeBatches(basePlan, baseOp)(ColumnKernel.countByGroups(_, 0, found))
      }
    }

  @tailrec
  private def literalBase(op: PhysicalOp, seen: Int): Option[(PhysicalOp, Int)] = op match
    case scan @ PhysicalOp.Scan(PhysicalOp.Kind.Strings, _) => Some((scan, seen))
    case PhysicalOp.Filter(child, PhysicalOp.Slot.Element) => literalBase(child, seen + 1)
    case _ => None

  private def aligned(plan: Plan[_], op: PhysicalOp): Boolean = (plan, op) match
    case (_: Plan.Source[_], PhysicalOp.Scan(PhysicalOp.Kind.Ints, _)) => true
    case (
          Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Key)), _),
          PhysicalOp.Column(child, 0),
        ) =>
      child.kind eq PhysicalOp.Kind.Pairs
    case (
          Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Value)), _),
          PhysicalOp.Column(child, 1),
        ) =>
      child.kind eq PhysicalOp.Kind.Pairs
    case _ => false

  private def longAligned(plan: Plan[_], op: PhysicalOp): Boolean = (plan, op) match
    case (_: Plan.Source[_], PhysicalOp.Scan(PhysicalOp.Kind.Longs, _)) => true
    case _ => false

  private def stringAligned(plan: Plan[_]): Boolean = plan match
    case _: Plan.Source[_] => true
    case _ => false
