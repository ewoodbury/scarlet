package com.ewoodbury.scarlet.core

/**
 * A wide window stored as [[Rel.Window]].
 *
 * SQL calls [[com.ewoodbury.scarlet.api.DistCollection.windowColumns]]. A wide column child keeps
 * that rel. A typed child stays [[Plan.WindowOp]]: inlining it would make the wide stage refuse
 * the kind. There is no element window, so this node has no kind.
 */
private[scarlet] object TypedWindow:

  def plan(
      source: Plan[WideRow],
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  ): Plan[WideRow] =
    RelOf
      .fromWide(source)
      .filter(RelOf.columnTree)
      .map { rel =>
        Plan.RelOp(Rel.Window(rel, partitions, keys, calls, frame), PlanOf.sources(source))
      }
      .getOrElse(Plan.WindowOp(source, partitions, keys, calls, frame))
