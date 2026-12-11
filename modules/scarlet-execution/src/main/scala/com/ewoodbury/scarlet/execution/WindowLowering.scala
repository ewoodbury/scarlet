package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.{SortKey, WindowCall, WindowFrame}

/**
 * Lowering for [[com.ewoodbury.scarlet.core.Rel.Window]].
 *
 * A wide column tree with a known schema lowers to [[PhysicalOp.WideWindow]]. Any other kind stays
 * on the row path. The trace name stays `WindowOp`.
 */
private[execution] object WindowLowering:

  def apply(
      child: PhysicalOp,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  ): Option[PhysicalOp] =
    if wideColumns(child) && calls.nonEmpty then
      Some(PhysicalOp.WideWindow(child, partitions, keys, calls, frame))
    else
      LoweringTrace.note("WindowOp", child.kind, "WindowLowering")
      None

  private def wideColumns(op: PhysicalOp): Boolean = op.kind match
    case PhysicalOp.Kind.Columns => WideLowering.fieldsOf(op).isDefined
    case _ => false
