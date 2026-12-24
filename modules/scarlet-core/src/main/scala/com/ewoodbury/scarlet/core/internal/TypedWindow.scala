package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.Row

/**
 * A window stored as [[Rel.Window]].
 *
 * SQL calls [[com.ewoodbury.scarlet.api.Dataset.windowColumns]]. A wide column child keeps that
 * rel and the child's sources. A child that is not a wide column tree stores [[Rel.ElemScan]] and
 * the child plan as its one source. [[PhysicalPlanner]] ranks that plan. Inlining the child rel
 * would make the wide stage refuse a typed kind. There is no element window, so this node has no
 * kind.
 */
private[scarlet] object TypedWindow:

  def plan(
      source: Plan[Row],
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  ): Plan[Row] =
    RelOf
      .fromWide(source)
      .filter(RelOf.columnTree)
      .map { rel =>
        Plan.RelOp(Rel.Window(rel, partitions, keys, calls, frame), PlanOf.sources(source))
      }
      .getOrElse(
        Plan.RelOp(
          Rel.Window(Rel.ElemScan(), partitions, keys, calls, frame),
          Vector(source),
        ),
      )
