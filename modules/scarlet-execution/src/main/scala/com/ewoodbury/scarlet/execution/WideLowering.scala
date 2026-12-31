package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Schema of a wide physical operator.
 *
 * Filter, project, compute, join, group, sort, and limit are lowered by [[PhysicalPlanner]]. This
 * object only answers the column list those physical nodes publish, and whether two join keys
 * agree.
 */
private[execution] object WideLowering:

  private[execution] def fieldsOf(op: PhysicalOp): Option[Vector[ColumnField]] = op match
    case PhysicalOp.Scan(PhysicalOp.Kind.Columns, stream: StreamedPartitions) =>
      Some(stream.schema)
    case PhysicalOp.Scan(PhysicalOp.Kind.Columns, partitions) =>
      schema(partitions)
    case PhysicalOp.WideFilter(child, _, _) =>
      fieldsOf(child)
    case PhysicalOp.WideProject(_, _, fields) => Some(fields)
    case PhysicalOp.WideJoin(left, right, _, rightKey, _, _) =>
      joinedFields(left, right, rightKey)
    case PhysicalOp.WideGroup(child, key, measure, key2, distinct, textMin) =>
      fieldsOf(child).flatMap { fields =>
        com.ewoodbury.scarlet.core.internal.WideAggregate
          .output(fields, key, measure, key2, distinct, textMin)
      }
    case PhysicalOp.WideGroupList(child, keys, measures) =>
      fieldsOf(child).flatMap(fields => GroupShape.output(fields, keys, measures))
    case PhysicalOp.WideSort(child, _) => fieldsOf(child)
    case PhysicalOp.WideLimit(child, _, _) => fieldsOf(child)
    case PhysicalOp.WideUnnest(_, _, _, _, fields) => Some(fields)
    case PhysicalOp.WideDistinct(child) => fieldsOf(child)
    case PhysicalOp.WideSetOp(left, right, _, _) => sameFields(left, right)
    case PhysicalOp.WideWindow(child, _, _, calls, _) =>
      fieldsOf(child).map(fields => fields ++ calls.map(call => WindowFn.fieldOf(call, fields)))
    case PhysicalOp.Union(left, right) => sameFields(left, right)
    case _ =>
      None

  /**
   * Lowers `plan` for a single-column aggregate. [[Some]] gives the lowered op and the kind of the
   * field at `ordinal` when columnar execution is on, the plan lowers to a columns node, and the
   * ordinal is in range; [[None]] otherwise.
   */
  private[execution] def loweredColumn(
      plan: Plan[Row],
      ordinal: Int,
      query: QueryContext,
  ): Option[(PhysicalOp, ColumnKind)] =
    if (!query.conf.columnarExecution) then None
    else
      PhysicalPlanner.lower(plan, query).flatMap { op =>
        if (op.kind eq PhysicalOp.Kind.Columns) then
          fieldsOf(op).flatMap { fields =>
            fields.lift(ordinal).map(f => (op, f.kind))
          }
        else None
      }

  private def sameFields(left: PhysicalOp, right: PhysicalOp): Option[Vector[ColumnField]] =
    (fieldsOf(left), fieldsOf(right)) match
      case (Some(leftFields), Some(rightFields))
          if com.ewoodbury.scarlet.core.internal.Schema.same(leftFields, rightFields) =>
        Some(leftFields)
      case _ =>
        None

  private def joinedFields(
      left: PhysicalOp,
      right: PhysicalOp,
      rightKey: Int,
  ): Option[Vector[ColumnField]] =
    (fieldsOf(left), fieldsOf(right)) match
      case (Some(leftFields), Some(rightFields)) if rightKey >= 0 && rightKey < rightFields.size =>
        Some(leftFields ++ rightFields.zipWithIndex.collect {
          case (field, ordinal) if ordinal != rightKey => field
        })
      case _ =>
        None

  private[execution] def keysMatch(
      left: Vector[ColumnField],
      right: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
  ): Boolean =
    columnKind(left, leftKey).exists { kind =>
      columnKind(right, rightKey).exists { other =>
        joinKey(kind) && joinKey(other) && (sameKind(kind, other) || (decimal(kind) && decimal(
          other,
        )))
      }
    }

  private def columnKind(fields: Vector[ColumnField], ordinal: Int): Option[
    com.ewoodbury.scarlet.core.ColumnKind,
  ] =
    fields.lift(ordinal).map(_.kind)

  private def schema(
      partitions: Seq[com.ewoodbury.scarlet.core.internal.Partition[?]],
  ): Option[Vector[ColumnField]] =
    val tables = partitions.map(_.data).collect { case columns: WideColumns => columns }
    if tables.size == partitions.size && tables.nonEmpty then
      val fields = tables.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
      if tables.forall(table => Schema.same(table.fields, fields)) then Some(fields) else None
    else WidePack.fieldsFromParts(partitions)

  private def joinKey(kind: com.ewoodbury.scarlet.core.ColumnKind): Boolean = kind match
    case com.ewoodbury.scarlet.core.ColumnKind.Int32 |
        com.ewoodbury.scarlet.core.ColumnKind.Int64 |
        com.ewoodbury.scarlet.core.ColumnKind.Decimal(_, _) |
        com.ewoodbury.scarlet.core.ColumnKind.Date |
        com.ewoodbury.scarlet.core.ColumnKind.Timestamp |
        com.ewoodbury.scarlet.core.ColumnKind.Time | com.ewoodbury.scarlet.core.ColumnKind.Binary |
        com.ewoodbury.scarlet.core.ColumnKind.Uuid | com.ewoodbury.scarlet.core.ColumnKind.Utf8 =>
      true
    case _ => false

  private def decimal(kind: com.ewoodbury.scarlet.core.ColumnKind): Boolean = kind match
    case com.ewoodbury.scarlet.core.ColumnKind.Decimal(_, _) => true
    case _ => false

  private def sameKind(
      left: com.ewoodbury.scarlet.core.ColumnKind,
      right: com.ewoodbury.scarlet.core.ColumnKind,
  ): Boolean = Schema.sameKind(left, right)
