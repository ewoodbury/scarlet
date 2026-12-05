package com.ewoodbury.scarlet.core

/**
 * The scans that feed a wide plan, in left-to-right order. Nothing is executed.
 */
object PlanOf:

  def sources(plan: Plan[WideRow]): Vector[Plan[WideRow]] = plan match
    case source: Plan.Source[WideRow] => Vector(source)
    case Plan.UnionOp(left, right) => sources(left) ++ sources(right)
    case Plan.DistinctOp(source) => sources(source)
    case Plan.IntersectOp(left, right, _) => sources(left) ++ sources(right)
    case Plan.ExceptOp(left, right, _) => sources(left) ++ sources(right)
    case Plan.WindowOp(source, _, _, _, _) => sources(source)
    case Plan.RelOp(_, sources) => sources
    case _ => throw new IllegalArgumentException("plan has no rel source")
