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
    case Plan.IntersectOp(left, right, _) => sameFields(left, right)
    case Plan.ExceptOp(left, right, _) => sameFields(left, right)
    case Plan.WindowOp(source, _, _, calls, _) =>
      known(source).map(fields => fields ++ calls.map(call => WindowFn.fieldOf(call, fields)))
    case Plan.RelOp(rel, _) => knownRel(rel)
    case _ =>
      None

  private def knownRel(rel: Rel): Option[Vector[ColumnField]] = rel match
    case Rel.Scan(schema) if schema.fields.nonEmpty => Some(schema.fields)
    case Rel.Scan(_) => None
    case Rel.Filter(input, _, _) => knownRel(input)
    case Rel.Project(input, spec) =>
      knownRel(input).flatMap { fields =>
        if spec.forall((ordinal, _) => ordinal >= 0 && ordinal < fields.size) then
          Some(spec.map((ordinal, name) => fields(ordinal).copy(name = name)))
        else None
      }
    case Rel.Compute(input, expr, name) =>
      knownRel(input).flatMap { fields =>
        ColumnExpr.resultKind(expr, fields).map(kind => fields :+ ColumnField(name, kind))
      }
    case Rel.Join(left, right, _, rightKey, _, _) =>
      joinedRel(knownRel(left), knownRel(right), rightKey.ordinal)
    case Rel.Aggregate(input, keys, measures) =>
      knownRel(input).flatMap(fields => GroupShape.output(fields, keys, measures))
    case Rel.Sort(input, _) => knownRel(input)
    case Rel.Limit(input, _, _) => knownRel(input)
    case Rel.Distinct(input) => knownRel(input)
    case Rel.Union(left, right) => sameRel(left, right)
    case Rel.Intersect(left, right, _) => sameRel(left, right)
    case Rel.Except(left, right, _) => sameRel(left, right)
    case Rel.Window(input, _, _, calls, _) =>
      knownRel(input).map(fields => fields ++ calls.map(call => WindowFn.fieldOf(call, fields)))

  private def sameRel(left: Rel, right: Rel): Option[Vector[ColumnField]] =
    (knownRel(left), knownRel(right)) match
      case (Some(leftFields), Some(rightFields)) if Schema.same(leftFields, rightFields) =>
        Some(leftFields)
      case _ => None

  private def joinedRel(
      left: Option[Vector[ColumnField]],
      right: Option[Vector[ColumnField]],
      rightKey: Int,
  ): Option[Vector[ColumnField]] = (left, right) match
    case (Some(leftFields), Some(rightFields)) if rightKey >= 0 && rightKey < rightFields.size =>
      Some(leftFields ++ rightFields.zipWithIndex.collect {
        case (field, ordinal) if ordinal != rightKey => field
      })
    case _ => None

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
