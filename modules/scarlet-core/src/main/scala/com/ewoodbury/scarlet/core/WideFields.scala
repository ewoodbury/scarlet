package com.ewoodbury.scarlet.core

/**
 * Schema already stored on a wide plan, when every partition agrees.
 *
 * Used to reject an expression before a job starts. A plan whose schema is not on the source
 * returns [[None]], and execution checks again.
 */
private[scarlet] object WideFields:

  def known(plan: Plan[WideRow]): Option[Vector[ColumnField]] = plan match
    case Plan.Source(partitions, _) =>
      val tables = partitions.flatMap(_.data match
        case columns: WideColumns => Some(columns.fields)
        case _ => None)
      tables match
        case first +: rest
            if tables.size == partitions.size && rest
              .forall(fields => Schema.same(fields, first)) =>
          Some(first)
        case _ =>
          None
    case Plan.WideFilterOp(source, _, _) => known(source)
    case Plan.WideProjectOp(source, spec) =>
      known(source).flatMap { fields =>
        if (spec.forall((ordinal, _) => ordinal >= 0 && ordinal < fields.size)) then
          Some(spec.map((ordinal, name) => fields(ordinal).copy(name = name)))
        else None
      }
    case Plan.WideComputeOp(source, expr, name) =>
      known(source).flatMap { fields =>
        ColumnExpr.resultKind(expr, fields).map(kind => fields :+ ColumnField(name, kind))
      }
    case Plan.WideJoinOp(left, right, _, rightKey, _) =>
      joined(left, right, rightKey.ordinal)
    case Plan.WideLeftJoinOp(left, right, _, rightKey, _) =>
      joined(left, right, rightKey.ordinal)
    case Plan.WideGroupOp(source, keys, measures) =>
      known(source).flatMap(fields => GroupShape.output(fields, keys, measures))
    case Plan.WideSortOp(source, _) => known(source)
    case Plan.WideLimitOp(source, _, _) => known(source)
    case Plan.DistinctOp(source) => known(source)
    case Plan.UnionOp(left, right) => sameFields(left, right)
    case Plan.IntersectOp(left, right) => sameFields(left, right)
    case Plan.ExceptOp(left, right) => sameFields(left, right)
    case Plan.WindowOp(source, _, _, calls) =>
      known(source).map(fields =>
        fields ++ calls.map(call => ColumnField(call.name, ColumnKind.Int64)),
      )
    case Plan.RelOp(Rel.Scan(schema)) => Some(schema.fields)
    case _ =>
      None

  private def sameFields(left: Plan[WideRow], right: Plan[WideRow]): Option[Vector[ColumnField]] =
    (known(left), known(right)) match
      case (Some(leftFields), Some(rightFields)) if Schema.same(leftFields, rightFields) =>
        Some(leftFields)
      case _ =>
        None

  private def joined(
      left: Plan[WideRow],
      right: Plan[WideRow],
      rightKey: Int,
  ): Option[Vector[ColumnField]] =
    (known(left), known(right)) match
      case (Some(leftFields), Some(rightFields)) if rightKey >= 0 && rightKey < rightFields.size =>
        Some(leftFields ++ rightFields.zipWithIndex.collect {
          case (field, ordinal) if ordinal != rightKey => field
        })
      case _ =>
        None
