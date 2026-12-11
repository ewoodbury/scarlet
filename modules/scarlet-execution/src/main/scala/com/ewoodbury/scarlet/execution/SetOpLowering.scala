package com.ewoodbury.scarlet.execution

/**
 * Lowering for a typed Rel.Intersect and a typed Rel.Except.
 *
 * A wide column tree with a known schema lowers to [[PhysicalOp.WideIntersect]] or
 * [[PhysicalOp.WideExcept]]. Any other kind stays on the row path.
 */
private[execution] object SetOpLowering:

  def intersect(left: PhysicalOp, right: PhysicalOp, all: Boolean): Option[PhysicalOp] =
    lower(left, right, intersect = true, all)

  def except(left: PhysicalOp, right: PhysicalOp, all: Boolean): Option[PhysicalOp] =
    lower(left, right, intersect = false, all)

  private def lower(
      left: PhysicalOp,
      right: PhysicalOp,
      intersect: Boolean,
      all: Boolean,
  ): Option[PhysicalOp] =
    if wideColumns(left) && wideColumns(right) then
      if intersect then Some(PhysicalOp.WideIntersect(left, right, all))
      else Some(PhysicalOp.WideExcept(left, right, all))
    else
      val name = if intersect then "IntersectOp" else "ExceptOp"
      LoweringTrace.note(name, left.kind, right.kind, "SetOpLowering")
      None

  private def wideColumns(op: PhysicalOp): Boolean = op.kind match
    case PhysicalOp.Kind.Columns => WideLowering.fieldsOf(op).isDefined
    case _ => false
