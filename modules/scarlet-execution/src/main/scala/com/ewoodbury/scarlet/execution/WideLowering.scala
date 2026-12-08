package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*

/**
 * Schema of a wide physical operator.
 *
 * Filter, project, compute, join, group, sort, and limit are lowered by [[RelStage]]. This object
 * only answers the column list those physical nodes publish, and whether two join keys agree.
 */
private[execution] object WideLowering:

  private[execution] def fieldsOf(op: PhysicalOp): Option[Vector[ColumnField]] = op match
    case PhysicalOp.Scan(PhysicalOp.Kind.Columns, partitions) =>
      schema(partitions)
    case PhysicalOp.WideFilter(child, _, _) =>
      fieldsOf(child)
    case PhysicalOp.WideProject(child, spec) =>
      fieldsOf(child).flatMap { fields =>
        spec.foldLeft(Option(Vector.empty[ColumnField])) { case (acc, (expr, name)) =>
          acc.flatMap { out =>
            expr match
              case Expr.Col(at) => fields.lift(at).map(field => out :+ field.copy(name = name))
              case call => Expr.kind(call, fields).map(kind => out :+ ColumnField(name, kind))
          }
        }
      }
    case PhysicalOp.WideHashJoin(left, right, _, rightKey) =>
      joinedFields(left, right, rightKey)
    case PhysicalOp.WideBroadcastJoin(left, right, _, rightKey) =>
      joinedFields(left, right, rightKey)
    case PhysicalOp.WideHashLeftJoin(left, right, _, rightKey) =>
      joinedFields(left, right, rightKey)
    case PhysicalOp.WideBroadcastLeftJoin(left, right, _, rightKey) =>
      joinedFields(left, right, rightKey)
    case PhysicalOp.WideGroup(child, key, measure, key2, distinct, textMin, sum2) =>
      fieldsOf(child).flatMap { fields =>
        com.ewoodbury.scarlet.core.WideAggregate
          .output(fields, key, measure, key2, distinct, textMin, sum2)
      }
    case PhysicalOp.WideGroupList(child, keys, measures) =>
      fieldsOf(child).flatMap(fields => GroupShape.output(fields, keys, measures))
    case PhysicalOp.WideSort(child, _) => fieldsOf(child)
    case PhysicalOp.WideLimit(child, _, _) => fieldsOf(child)
    case PhysicalOp.WideDistinct(child) => fieldsOf(child)
    case PhysicalOp.WideIntersect(left, right, _) => sameFields(left, right)
    case PhysicalOp.WideExcept(left, right, _) => sameFields(left, right)
    case PhysicalOp.WideWindow(child, _, _, calls, _) =>
      fieldsOf(child).map(fields => fields ++ calls.map(call => WindowFn.fieldOf(call, fields)))
    case PhysicalOp.Union(left, right) => sameFields(left, right)
    case _ =>
      None

  private def sameFields(left: PhysicalOp, right: PhysicalOp): Option[Vector[ColumnField]] =
    (fieldsOf(left), fieldsOf(right)) match
      case (Some(leftFields), Some(rightFields))
          if com.ewoodbury.scarlet.core.Schema.same(leftFields, rightFields) =>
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
    if (ordinal >= 0 && ordinal < fields.size) then Some(fields(ordinal).kind) else None

  private def schema(
      partitions: Seq[com.ewoodbury.scarlet.core.Partition[_]],
  ): Option[Vector[ColumnField]] =
    val tables = partitions.map(_.data).collect { case columns: WideColumns => columns }
    if tables.size == partitions.size && tables.nonEmpty then
      val fields = tables.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
      if tables.forall(table => Schema.same(table.fields, fields)) then Some(fields) else None
    else WidePack.fieldsFromParts(partitions)

  private def joinKey(kind: com.ewoodbury.scarlet.core.ColumnKind): Boolean = kind match
    case com.ewoodbury.scarlet.core.ColumnKind.Int32 |
        com.ewoodbury.scarlet.core.ColumnKind.Int64 |
        com.ewoodbury.scarlet.core.ColumnKind.Decimal(_, _) =>
      true
    case _ => false

  private def decimal(kind: com.ewoodbury.scarlet.core.ColumnKind): Boolean = kind match
    case com.ewoodbury.scarlet.core.ColumnKind.Decimal(_, _) => true
    case _ => false

  private def sameKind(
      left: com.ewoodbury.scarlet.core.ColumnKind,
      right: com.ewoodbury.scarlet.core.ColumnKind,
  ): Boolean = Schema.sameKind(left, right)
