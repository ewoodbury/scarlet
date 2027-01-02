package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/** One test a scan applies itself, over the scan's own columns. It is kept for row estimates. */
private[execution] enum ScanTest:
  case Column(at: Int, compare: ColumnCompare)
  case Flag(expr: Expr)

/**
 * Moves filters into scans that apply them exactly.
 *
 * A pushed predicate is a hint, so the filter normally stays above the scan and every column it
 * reads is decoded and handed over, only to be tested again. An [[ExactPredicateSource]] returns
 * just the rows its predicate accepts. Such a filter leaves the plan here, and a column that only
 * the filter read leaves the projection with it: `WHERE comment NOT LIKE '%x%'` then tests bytes
 * and never builds a string.
 *
 * A test moves only when every step from the filter down to the scan passes the column through
 * unchanged and keeps no count of its rows. Floating point tests stay above the scan.
 */
private[execution] object TableScanExact:

  /** A test that moved: what the scan evaluates, and the same test for the estimates. */
  final case class Applied(predicate: TablePredicate, test: ScanTest)

  /** `rel` without the tests that moved, and the ones each source took, by source ordinal. */
  final case class Split(rel: Rel, applied: Vector[Vector[Applied]]):
    def of(source: Int): Vector[Applied] =
      applied.lift(source).getOrElse(Vector.empty[Applied])

  private type Found = Vector[(Int, Applied)]
  private val Nowhere: Found = Vector.empty[(Int, Applied)]

  def split(
      rel: Rel,
      sources: Vector[Plan[?]],
      needed: Option[Set[Int]] = None,
  ): Split =
    val schemas = sources.map {
      case scan: Plan.TableScan =>
        scan.source match
          case exact: ExactPredicateSource => Some(exact.schema)
          case _ => None
      case _ => None
    }
    // With an input limit the source reads every row, so that the count is of the whole table.
    val usable = schemas.exists(_.isDefined) && QueryOptions.current.maxInputRows.isEmpty &&
      TableScanProjection.scanCount(rel) == sources.size
    if !usable then Split(rel, Vector.empty[Vector[Applied]])
    else
      val (kept, found) = walk(rel, 0, schemas)
      Split(
        prune(kept, needed),
        sources.indices.map(at => found.collect { case (`at`, one) => one }).toVector,
      )

  /**
   * Drops computed project columns above the last column the parent reads. A moved filter leaves
   * the computed columns that fed it behind; the caller's needed output tells which trailing
   * columns no one reads. Columns keep their ordinals, so references in the plan stay valid.
   */
  private def prune(rel: Rel, needed: Option[Set[Int]]): Rel =
    needed match
      case None => rel
      case Some(wanted) =>
        rel match
          case Rel.Project(inner, spec, None) =>
            if wanted.exists(ordinal => ordinal < 0 || ordinal >= spec.size) then rel
            else
              val last = wanted.foldLeft(-1)(math.max)
              val keep = if last < 0 then math.min(1, spec.size) else last + 1
              val trimmed = if keep < spec.size then spec.take(keep) else spec
              val read = trimmed.flatMap((expr, _) => Expr.columns(expr)).toSet
              val prunedInner = prune(inner, Some(read))
              if (trimmed eq spec) && (prunedInner eq inner) then rel
              else Rel.Project(prunedInner, trimmed, None)
          case Rel.Filter(inner, column, compare) =>
            Rel.Filter(prune(inner, Some(wanted + column)), column, compare)
          case Rel.Aggregate(inner, keys, measures, None) =>
            val used = (keys ++ measures.map(_.source)).toSet
            Rel.Aggregate(prune(inner, Some(used)), keys, measures, None)
          case Rel.Sort(inner, keys, None) =>
            Rel.Sort(prune(inner, Some(wanted ++ keys.map(_.ordinal))), keys, None)
          case Rel.Limit(inner, count, skip) =>
            Rel.Limit(prune(inner, Some(wanted)), count, skip)
          case _ => rel

  /** The predicate a source must apply, from the tests that moved and the hints that did not. */
  def predicate(applied: Vector[Applied], hint: Option[TablePredicate]): Option[TablePredicate] =
    (applied.map(_.predicate) ++ hint)
      .reduceLeftOption(TablePredicate.And(_, _))
      .map(TablePredicateSimplify.simplify)

  private type Schemas = Vector[Option[Vector[ColumnField]]]

  private def walk(rel: Rel, offset: Int, schemas: Schemas): (Rel, Found) =
    def pair(left: Rel, right: Rel)(make: (Rel, Rel) => Rel): (Rel, Found) =
      val (newLeft, one) = walk(left, offset, schemas)
      val (newRight, two) = walk(right, offset + TableScanProjection.scanCount(left), schemas)
      (make(newLeft, newRight), one ++ two)
    def single(input: Rel)(make: Rel => Rel): (Rel, Found) =
      val (below, found) = walk(input, offset, schemas)
      (make(below), found)
    rel match
      case Rel.Filter(input, column, compare) =>
        val (below, found) = walk(input, offset, schemas)
        val (kept, own) = filter(below, column, compare, offset, schemas)
        (kept, found ++ own)
      case found: Rel.Project => single(found.input)(below => found.copy(input = below))
      case found: Rel.Aggregate => single(found.input)(below => found.copy(input = below))
      case found: Rel.Sort => single(found.input)(below => found.copy(input = below))
      case found: Rel.Limit => single(found.input)(below => found.copy(input = below))
      case found: Rel.Distinct => single(found.input)(below => found.copy(input = below))
      case found: Rel.Window => single(found.input)(below => found.copy(input = below))
      case found: Rel.Unnest => single(found.input)(below => found.copy(input = below))
      case found: Rel.Join =>
        pair(found.left, found.right)((l, r) => found.copy(left = l, right = r))
      case found: Rel.Union =>
        pair(found.left, found.right)((l, r) => found.copy(left = l, right = r))
      case found: Rel.Intersect =>
        pair(found.left, found.right)((l, r) => found.copy(left = l, right = r))
      case found: Rel.Except =>
        pair(found.left, found.right)((l, r) => found.copy(left = l, right = r))
      case _: Rel.Scan | _: Rel.ElemScan | _: Rel.FilterOpaque => (rel, Nowhere)

  private def filter(
      input: Rel,
      column: Int,
      compare: ColumnCompare,
      offset: Int,
      schemas: Schemas,
  ): (Rel, Found) =
    val stored = for
      (leaf, at) <- origin(input, offset, column)
      found <- compared(schemas, leaf, at, compare)
    yield (leaf, Applied(found, ScanTest.Column(at, compare)))
    stored match
      case Some(moved) => (input, Vector(moved))
      case None =>
        input match
          case project @ Rel.Project(inner, spec, None) if TableScanPredicate.positive(compare) =>
            spec.lift(column) match
              case Some((expr: Expr.Call, name)) =>
                val (rest, moved) = spine(expr, inner, offset, schemas)
                // A row that is left passed the whole condition, so what replaces the flag is
                // still true above the filter.
                def flag(value: Expr): Rel =
                  project.copy(spec = spec.zipWithIndex.map { (entry, at) =>
                    if at == column then (value, name) else entry
                  })
                if moved.isEmpty then (Rel.Filter(input, column, compare), moved)
                else
                  rest match
                    case Some(left) => (Rel.Filter(flag(left), column, compare), moved)
                    case None => (flag(Expr.lit(ColumnLiteral.Bool(true))), moved)
              case _ => (Rel.Filter(input, column, compare), Nowhere)
          case _ => (Rel.Filter(input, column, compare), Nowhere)

  /** The `AND`ed parts of `expr` that a scan can take, and what is left of it. */
  private def spine(
      expr: Expr,
      rel: Rel,
      offset: Int,
      schemas: Schemas,
  ): (Option[Expr], Found) =
    expr match
      case Expr.Call(ColumnExpr.And(l, r), args) =>
        (args.lift(l), args.lift(r)) match
          case (Some(left), Some(right)) =>
            val (leftRest, one) = spine(left, rel, offset, schemas)
            val (rightRest, two) = spine(right, rel, offset, schemas)
            val rest = (leftRest, rightRest) match
              case (Some(a), Some(b)) =>
                Some(Expr.Call(ColumnExpr.And(0, 1), Vector(a, b)))
              case (a, b) => a.orElse(b)
            (rest, one ++ two)
          case _ => (Some(expr), Nowhere)
      case _ =>
        exact(expr, rel, offset, schemas) match
          case Some((leaf, predicate, test)) =>
            (None, Vector((leaf, Applied(predicate, ScanTest.Flag(test)))))
          case None => (Some(expr), Nowhere)

  /** One test on one source, with its columns renamed to that source's. */
  private def exact(
      expr: Expr,
      rel: Rel,
      offset: Int,
      schemas: Schemas,
  ): Option[(Int, TablePredicate, Expr)] =
    def absent(args: Vector[Expr], input: Int): Option[(Int, String, Expr)] =
      for
        case Expr.Col(ordinal) <- args.lift(input)
        (leaf, at) <- origin(rel, offset, ordinal)
        schema <- schemas.lift(leaf).flatten
        field <- schema.lift(at)
      yield (leaf, field.name, Expr.Call(ColumnExpr.IsNull(0), Vector(Expr.Col(at))))
    // A reference to a computed boolean column descends through the project that defines it.
    expr match
      case Expr.Col(ordinal) =>
        rel match
          case Rel.Project(inner, spec, None) =>
            spec.lift(ordinal).flatMap { (source, _) =>
              source match
                case Expr.Col(src) => exact(Expr.Col(src), inner, offset, schemas)
                case other => exact(other, inner, offset, schemas)
            }
          case Rel.Filter(inner, _, _) => exact(expr, inner, offset, schemas)
          case Rel.Sort(inner, _, None) => exact(expr, inner, offset, schemas)
          case Rel.Distinct(inner) => exact(expr, inner, offset, schemas)
          case _ => None
      case Expr.Call(ColumnExpr.And(l, r), args) =>
        for
          left <- args.lift(l).flatMap(exact(_, rel, offset, schemas))
          right <- args.lift(r).flatMap(exact(_, rel, offset, schemas))
          if left._1 == right._1
        yield (
          left._1,
          TablePredicate.And(left._2, right._2),
          Expr.Call(ColumnExpr.And(0, 1), Vector(left._3, right._3)),
        )
      case Expr.Call(ColumnExpr.Compare(op, l, r), args) =>
        for
          case Expr.Col(ordinal) <- args.lift(l)
          value <- args.lift(r).flatMap(Expr.literal)
          (leaf, at) <- origin(rel, offset, ordinal)
          found <- compared(schemas, leaf, at, ColumnCompare(op, value))
        yield (
          leaf,
          found,
          Expr.Call(ColumnExpr.Compare(op, 0, 1), Vector(Expr.Col(at), Expr.lit(value))),
        )
      case Expr.Call(ColumnExpr.IsNull(input), args) =>
        absent(args, input).map((leaf, name, test) => (leaf, TablePredicate.IsNull(name), test))
      case Expr.Call(ColumnExpr.Not(input), args) =>
        args.lift(input).flatMap {
          case Expr.Call(ColumnExpr.IsNull(inner), innerArgs) =>
            absent(innerArgs, inner).map { (leaf, name, test) =>
              val present = Expr.Call(ColumnExpr.Not(0), Vector(test))
              (leaf, TablePredicate.IsNotNull(name), present)
            }
          case _ => None
        }
      case Expr.Call(ColumnExpr.Or(l, r), args) =>
        for
          left <- args.lift(l)
          right <- args.lift(r)
          (leaf, one, oneTest) <- exact(left, rel, offset, schemas)
          (other, two, twoTest) <- exact(right, rel, offset, schemas)
          if leaf == other
        yield (
          leaf,
          TablePredicate.Or(one, two),
          Expr.Call(ColumnExpr.Or(0, 1), Vector(oneTest, twoTest)),
        )
      case _ => None

  private def compared(
      schemas: Schemas,
      leaf: Int,
      at: Int,
      compare: ColumnCompare,
  ): Option[TablePredicate] =
    for
      schema <- schemas.lift(leaf).flatten
      field <- schema.lift(at)
      if decided(field.kind, compare.literal)
      found <- TableScanPredicate.convertCompare(schema, at, compare)
    yield found

  /** Kinds and literals every scan path answers with yes or no, null being no. */
  private def decided(kind: ColumnKind, literal: ColumnLiteral): Boolean = (kind, literal) match
    case (ColumnKind.Int32, _: (ColumnLiteral.Int32 | ColumnLiteral.Int32s)) => true
    case (ColumnKind.Int64, _: (ColumnLiteral.Int64 | ColumnLiteral.Int64s)) => true
    case (ColumnKind.Int64, _: (ColumnLiteral.Int32 | ColumnLiteral.Int32s)) => true
    case (ColumnKind.Int32, _: ColumnLiteral.Int64) => true
    case (ColumnKind.Date, _: (ColumnLiteral.Date | ColumnLiteral.Dates)) => true
    case (ColumnKind.Timestamp, _: (ColumnLiteral.Timestamp | ColumnLiteral.Timestamps)) => true
    case (ColumnKind.Decimal(_, _), _: (ColumnLiteral.Decimal | ColumnLiteral.Decimals)) => true
    case (ColumnKind.Decimal(_, _), _: (ColumnLiteral.Int32 | ColumnLiteral.Int64)) => true
    case (ColumnKind.Utf8, _: (ColumnLiteral.Utf8 | ColumnLiteral.Utf8s)) => true
    case _ => false

  /** The source and column that `ordinal` of `rel` copies, when nothing between changes it. */
  private def origin(rel: Rel, offset: Int, ordinal: Int): Option[(Int, Int)] = rel match
    case _: Rel.Scan => Option.when(ordinal >= 0)((offset, ordinal))
    case Rel.Filter(input, _, _) => origin(input, offset, ordinal)
    case Rel.Sort(input, _, None) => origin(input, offset, ordinal)
    case Rel.Distinct(input) => origin(input, offset, ordinal)
    case Rel.Project(input, spec, None) =>
      spec.lift(ordinal).flatMap {
        case (Expr.Col(source), _) => origin(input, offset, source)
        case _ => None
      }
    case Rel.Join(left, right, _, rightKey, _, outer, JoinPlace.Wide, _) =>
      for
        leftFields <- WideFields.knownRel(left)
        rightFields <- WideFields.knownRel(right)
        if rightKey.ordinal >= 0 && rightKey.ordinal < rightFields.size
        found <-
          if ordinal < leftFields.size then origin(left, offset, ordinal)
          else if outer then None
          else
            val slot = ordinal - leftFields.size
            val at = if slot < rightKey.ordinal then slot else slot + 1
            origin(right, offset + TableScanProjection.scanCount(left), at)
      yield found
    case _ => None
