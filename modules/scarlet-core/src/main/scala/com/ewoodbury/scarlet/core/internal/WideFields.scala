package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.ColumnField

/**
 * Schema already stored on a wide plan, when every partition agrees.
 *
 * Used to reject an expression before a job starts. A plan whose schema is not on the source
 * returns [[None]], and execution checks again.
 */
private[scarlet] object WideFields:

  def known(plan: Plan[?]): Option[Vector[ColumnField]] = plan match
    case Plan.TableScan(source) => Some(source.schema)
    case Plan.Source(partitions: StreamedPartitions, _) =>
      Some(partitions.schema)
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
    case Plan.RelOp(Rel.Window(Rel.ElemScan(_), _, _, calls, _), Vector(source)) =>
      known(source).map(fields => fields ++ calls.map(call => WindowFn.fieldOf(call, fields)))
    case Plan.RelOp(Rel.Distinct(Rel.ElemScan(_)), Vector(source)) => known(source)
    // A typed union stores the kindless node over two element placeholders; the plan-level walk
    // reads the child plans, the way the kinded arm it replaces did. A wide SQL union keeps wide
    // rel inputs and falls through to knownRel.
    case Plan.RelOp(Rel.Union(Rel.ElemScan(_), Rel.ElemScan(_)), Vector(left, right)) =>
      sameFields(left, right)
    // A typed set op stores the kindless node over two element placeholders; the plan-level walk
    // reads the child plans, the way the kinded arm it replaces did. The wide branch keeps wide
    // rel inputs and falls through to knownRel.
    case Plan.RelOp(
          Rel.Intersect(Rel.ElemScan(_), Rel.ElemScan(_), _) |
          Rel.Except(Rel.ElemScan(_), Rel.ElemScan(_), _),
          Vector(left, right),
        ) =>
      sameFields(left, right)
    case Plan.RelOp(rel, _) => knownRel(rel)
    case _ =>
      None

  /**
   * Per-planning-pass memo for [[knownRel]]; the caller owns it, so nothing retains plans between
   * passes.
   */
  final class KnownRelCache:
    private val entries = new java.util.HashMap[Rel, Option[Vector[ColumnField]]]()

    def get(rel: Rel): Option[Option[Vector[ColumnField]]] = Option(entries.get(rel))

    def put(rel: Rel, value: Option[Vector[ColumnField]]): Unit =
      val _ = entries.put(rel, value)

  def knownRel(rel: Rel): Option[Vector[ColumnField]] = knownRel(rel, new KnownRelCache())

  /** Memoized by node within one planning pass. */
  private[scarlet] def knownRel(rel: Rel, cache: KnownRelCache): Option[Vector[ColumnField]] =
    cache.get(rel) match
      case Some(hit) => hit
      case None =>
        val computed = rel match
          case Rel.Scan(schema, _) if schema.fields.nonEmpty => Some(schema.fields)
          case Rel.Scan(_, _) => None
          // An element chain reads one element, not a wide row, so it has no wide fields.
          case Rel.ElemScan(_) => None
          case Rel.FilterOpaque(input, _, _) => knownRel(input, cache)
          case Rel.Filter(input, _, _) => knownRel(input, cache)
          case Rel.Project(_, _, Some(_)) => None
          case Rel.Project(input, spec, None) =>
            knownRel(input, cache).flatMap(Expr.fields(_, spec))
          case Rel.Join(left, right, _, rightKey, _, _, JoinPlace.Wide, _) =>
            joinedRel(knownRel(left, cache), knownRel(right, cache), rightKey.ordinal)
          case _: Rel.Join => None
          case Rel.Aggregate(_, _, _, Some(_)) => None
          case Rel.Aggregate(input, keys, measures, None) =>
            knownRel(input, cache).flatMap(fields => GroupShape.output(fields, keys, measures))
          case Rel.Sort(_, _, Some(_)) => None
          case Rel.Sort(input, _, None) => knownRel(input, cache)
          case Rel.Limit(input, _, _) => knownRel(input, cache)
          case Rel.Distinct(input) => knownRel(input, cache)
          case Rel.Union(left, right) => sameRel(left, right, cache)
          case Rel.Intersect(left, right, _) => sameRel(left, right, cache)
          case Rel.Except(left, right, _) => sameRel(left, right, cache)
          case Rel.Window(input, _, _, calls, _) =>
            knownRel(input, cache).map(fields =>
              fields ++ calls.map(call => WindowFn.fieldOf(call, fields)),
            )
        cache.put(rel, computed)
        computed

  private def sameRel(left: Rel, right: Rel, cache: KnownRelCache): Option[Vector[ColumnField]] =
    (knownRel(left, cache), knownRel(right, cache)) match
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

  private def sameFields(left: Plan[?], right: Plan[?]): Option[Vector[ColumnField]] =
    (known(left), known(right)) match
      case (Some(leftFields), Some(rightFields)) if Schema.same(leftFields, rightFields) =>
        Some(leftFields)
      case _ =>
        None
