package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * A distinct `INTERSECT` or `EXCEPT` as a group by. Each side gets a column that names it, and a
 * group of equal rows is kept by the sides it has: both for `INTERSECT`, only the left one for
 * `EXCEPT`. So both sides run batch by batch on every worker, and a group that does not fit goes
 * to files like any other. Nulls are equal to each other in a group, as in a set operation.
 */
private[execution] object SetByGroup:

  private inline val Left = 1
  private inline val Right = 2

  /** None when the group table has no key of some kind, and then the rows are compared. */
  def apply(left: PhysicalOp, right: PhysicalOp, intersect: Boolean): Option[PhysicalOp] =
    for
      fields <- WideLowering.fieldsOf(left)
      others <- WideLowering.fieldsOf(right)
      if fields.nonEmpty && fields.map(_.name).distinct.sizeIs == fields.size
      if fields.corresponds(others)((a, b) => a.kind == b.kind)
      if fields.forall(field => keyed(field.kind, fields.size))
      first <- tagged(undoubled(left), fields, Left)
      second <- tagged(undoubled(right), fields, Right)
      if PhysicalPlanner.sameWideSchema(first, second)
      side = fields.size
      measures =
        if intersect then Vector(Measure.Max(side), Measure.Min(side))
        else Vector(Measure.Max(side))
      grouped <- PhysicalPlanner.group(
        PhysicalOp.Union(first, second),
        fields.indices.toVector,
        measures,
      )
      last = if intersect then Right else Left
      kept <- PhysicalPlanner.filter(grouped, side + 1, is(last))
      both <- if intersect then PhysicalPlanner.filter(kept, side + 2, is(Left)) else Some(kept)
      out <- PhysicalPlanner.project(both, named(fields))
    yield out

  /** The groups drop rows that are there twice, so a side does not have to. */
  private def undoubled(op: PhysicalOp): PhysicalOp = op match
    case PhysicalOp.WideDistinct(child) => child
    case other => other

  private def tagged(
      op: PhysicalOp,
      fields: Vector[ColumnField],
      side: Int,
  ): Option[PhysicalOp] =
    val name = Iterator.from(0).map(n => s"$$side$n").find(n => !fields.exists(_.name == n))
    val tag = Expr.Call(ColumnExpr.Lit(ColumnLiteral.Int32(side)), Vector.empty)
    PhysicalPlanner.project(op, named(fields) :+ (tag -> name.getOrElse("")))

  private def named(fields: Vector[ColumnField]): Vector[(Expr, String)] =
    fields.zipWithIndex.map((field, at) => Expr.Col(at) -> field.name)

  private def is(side: Int): ColumnCompare = ColumnCompare(CompareOp.Eq, ColumnLiteral.Int32(side))

  private def keyed(kind: ColumnKind, width: Int): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
        ColumnKind.Timestamp | ColumnKind.Time =>
      true
    case ColumnKind.Decimal(_, _) => width > 1
    case _ => false
