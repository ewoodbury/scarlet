package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.WideMembers
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/** Predicate pushdown and its `explain` rendering for [[TableScanRun]]. */
private[execution] object TableScanPredicate:

  /** A readable predicate for `explain`, using only public column names and cells. */
  private[execution] def describePredicate(predicate: TablePredicate): String = predicate match
    case TablePredicate.Compare(column, op, value) =>
      s"$column ${describeOp(op)} ${describeCell(value)}"
    case TablePredicate.IsNull(column) => s"$column IS NULL"
    case TablePredicate.IsNotNull(column) => s"$column IS NOT NULL"
    case TablePredicate.And(left, right) =>
      s"${describePredicate(left)} AND ${describePredicate(right)}"
    case TablePredicate.Or(left, right) =>
      s"(${describePredicate(left)} OR ${describePredicate(right)})"
    case TablePredicate.Not(input) => s"NOT (${describePredicate(input)})"

  private def describeOp(op: TableCompareOp): String = op match
    case TableCompareOp.Gt => ">"
    case TableCompareOp.Ge => ">="
    case TableCompareOp.Lt => "<"
    case TableCompareOp.Le => "<="
    case TableCompareOp.Eq => "="
    case TableCompareOp.Ne => "<>"
    case TableCompareOp.Like => "LIKE"
    case TableCompareOp.Unlike => "NOT LIKE"

  private def describeCell(cell: Cell): String = cell match
    case Cell.Int32(value) => value.toString
    case Cell.Int64(value) => value.toString
    case Cell.Float64(value) => value.toString
    case Cell.Float32(value) => value.toString
    case Cell.Bool(value) => value.toString
    case Cell.Utf8(value) => "'" + value.replace("'", "''") + "'"
    case Cell.Date(days) => s"date($days)"
    case Cell.Timestamp(micros) => s"timestamp($micros)"
    case Cell.Time(micros) => s"time($micros)"
    case Cell.Binary(value) => s"binary(${value.length} bytes)"
    case Cell.Uuid(msb, lsb) => s"uuid(${java.util.UUID(msb, lsb)})"
    case Cell.Decimal(_, scale, value) => s"$value scale $scale"
    case Cell.WideDecimal(_, scale, value) => s"$value scale $scale"
    case Cell.Struct(_) => "struct"
    case Cell.List(values) => s"list(${values.size} values)"
    case Cell.Map(entries) => s"map(${entries.size} entries)"
    case Cell.Null => "NULL"

  /** The simplified predicate pushable into leaf `leaf` of `rel`. */
  private[execution] def pushedPredicate(
      rel: Rel,
      leaf: Int,
      fields: Vector[ColumnField],
  ): Option[TablePredicate] =
    collectPredicate(rel, leaf, fields).map(TablePredicateSimplify.simplify)

  /**
   * Column-to-column comparisons of `rel` that read leaf `leaf` and may be applied during the
   * scan. Only the `And` spine of a positively tested computed condition contributes: a compare
   * under an `Or` is not a necessary condition, so it pushes nothing. Both sides must resolve to
   * the target leaf with ordered, kind-compatible kinds.
   */
  private[execution] def columnCompares(
      rel: Rel,
      leaf: Int,
      fields: Vector[ColumnField],
  ): Vector[ScanColumnCompare] =
    rel match
      case Rel.Filter(input, column, compare) =>
        val below = columnCompares(input, leaf, fields)
        input match
          case Rel.Project(inner, spec, None) if positive(compare) =>
            spec.lift(column).flatMap { (expr, _) =>
              expr match
                case Expr.Col(_) => None
                case _ => Some(compareSpine(expr, inner, 0, leaf, fields))
            } match
              case Some(own) => below ++ own
              case None => below
          case _ => below
      case Rel.Project(input, _, None) => columnCompares(input, leaf, fields)
      case Rel.Limit(input, _, _) => columnCompares(input, leaf, fields)
      case Rel.Sort(input, _, None) => columnCompares(input, leaf, fields)
      case Rel.Distinct(input) => columnCompares(input, leaf, fields)
      case Rel.Aggregate(input, _, _, _) => columnCompares(input, leaf, fields)
      case Rel.Window(input, _, _, _, _) => columnCompares(input, leaf, fields)
      case Rel.Unnest(input, _, _, _) => columnCompares(input, leaf, fields)
      case Rel.Join(left, right, _, _, _, _, _, _) =>
        if leaf < TableScanProjection.scanCount(left) then columnCompares(left, leaf, fields)
        else columnCompares(right, leaf - TableScanProjection.scanCount(left), fields)
      case binary @ (Rel.Union(_, _) | Rel.Intersect(_, _, _) | Rel.Except(_, _, _)) =>
        binarySide(binary, 0, leaf)
          .map { case (side, delta) =>
            columnCompares(side, leaf - delta, fields)
          }
          .getOrElse(Vector.empty[ScanColumnCompare])
      case _ => Vector.empty[ScanColumnCompare]

  /** The side of a set-op holding `leaf`, with how many scans precede it in that side's walk. */
  private def binarySide(rel: Rel, offset: Int, leaf: Int): Option[(Rel, Int)] = rel match
    case Rel.Union(left, right) =>
      Some(
        if leaf < offset + TableScanProjection.scanCount(left) then (left, 0)
        else (right, TableScanProjection.scanCount(left)),
      )
    case Rel.Intersect(left, right, _) =>
      Some(
        if leaf < offset + TableScanProjection.scanCount(left) then (left, 0)
        else (right, TableScanProjection.scanCount(left)),
      )
    case Rel.Except(left, right, _) =>
      Some(
        if leaf < offset + TableScanProjection.scanCount(left) then (left, 0)
        else (right, TableScanProjection.scanCount(left)),
      )
    case _ => None

  private def compareSpine(
      expr: Expr,
      rel: Rel,
      offset: Int,
      leaf: Int,
      fields: Vector[ColumnField],
  ): Vector[ScanColumnCompare] =
    expr match
      case Expr.Call(ColumnExpr.And(left, right), args) =>
        at(args, left)
          .map(compareSpine(_, rel, offset, leaf, fields))
          .getOrElse(Vector.empty[ScanColumnCompare]) ++
          at(args, right)
            .map(compareSpine(_, rel, offset, leaf, fields))
            .getOrElse(Vector.empty[ScanColumnCompare])
      case Expr.Call(ColumnExpr.Compare(op, left, right), args) =>
        (at(args, left), at(args, right)) match
          case (Some(Expr.Col(leftOrdinal)), Some(Expr.Col(rightOrdinal))) =>
            pairCompare(op, rel, offset, leaf, fields, leftOrdinal, rightOrdinal).toVector
          case _ => Vector.empty[ScanColumnCompare]
      case _ => Vector.empty[ScanColumnCompare]

  private def pairCompare(
      op: CompareOp,
      rel: Rel,
      offset: Int,
      leaf: Int,
      fields: Vector[ColumnField],
      leftOrdinal: Int,
      rightOrdinal: Int,
  ): Option[ScanColumnCompare] =
    for
      leftScan <- leafOrdinal(rel, offset, leaf, leftOrdinal)
      rightScan <- leafOrdinal(rel, offset, leaf, rightOrdinal)
      leftField <- fields.lift(leftScan)
      rightField <- fields.lift(rightScan)
      if compatible(op, leftField.kind, rightField.kind)
    yield ScanColumnCompare(
      leftField.name,
      convertOp(op),
      rightField.name,
    )

  /** Same kind, the int32/int64 and float32/float64 pairs, or decimals of the same scale. */
  private def compatible(op: CompareOp, left: ColumnKind, right: ColumnKind): Boolean =
    op match
      case CompareOp.Like | CompareOp.Unlike => false
      case _ =>
        (left, right) match
          case (ColumnKind.Int32 | ColumnKind.Int64, ColumnKind.Int32 | ColumnKind.Int64) => true
          case (
                ColumnKind.Float32 | ColumnKind.Float64,
                ColumnKind.Float32 | ColumnKind.Float64,
              ) =>
            true
          case (ColumnKind.Date, ColumnKind.Date) => true
          case (ColumnKind.Timestamp, ColumnKind.Timestamp) => true
          case (ColumnKind.Time, ColumnKind.Time) => true
          case (ColumnKind.Decimal(_, leftScale), ColumnKind.Decimal(_, rightScale)) =>
            leftScale == rightScale
          case _ => false

  /**
   * The predicate pushable into leaf `leaf` (counted over `Rel.Scan` leaves in tree order). Binary
   * nodes descend to the side holding the leaf; a filter above a binary node can only contribute
   * through its input. A filter above `Limit` (count or offset), `Aggregate`, or `Window` never
   * crosses it, and one above an outer join never reaches the null-supplying side: removing scan
   * rows under any of those would change which rows the node produces.
   */
  private def collectPredicate(
      rel: Rel,
      leaf: Int,
      fields: Vector[ColumnField],
  ): Option[TablePredicate] =
    rel match
      case _: Rel.Scan => None
      case Rel.Filter(input, column, compare) =>
        val below = collectPredicate(input, leaf, fields)
        val own =
          originOf(input, column, fields.size)
            .flatMap(ordinal => convertPredicate(fields, ordinal, compare))
            .orElse(computedPredicate(input, column, compare, leaf, fields))
        (below, own) match
          case (Some(left), Some(right)) => Some(TablePredicate.And(left, right))
          case (Some(one), None) => Some(one)
          case (None, Some(one)) => Some(one)
          case (None, None) => None
      case Rel.Project(input, _, None) => collectPredicate(input, leaf, fields)
      case Rel.Limit(input, _, _) => collectPredicate(input, leaf, fields)
      case Rel.Sort(input, _, None) => collectPredicate(input, leaf, fields)
      case Rel.Distinct(input) => collectPredicate(input, leaf, fields)
      // A filter below a limit, aggregate, or window already constrains its input subtree, so
      // descending finds it. The column walkers stop at these nodes, so a filter above them is
      // never pushed through.
      case Rel.Aggregate(input, _, _, _) => collectPredicate(input, leaf, fields)
      case Rel.Window(input, _, _, _, _) => collectPredicate(input, leaf, fields)
      case Rel.Unnest(input, _, _, _) => collectPredicate(input, leaf, fields)
      case Rel.Join(left, right, _, _, _, _, _, _) =>
        if leaf < TableScanProjection.scanCount(left) then collectPredicate(left, leaf, fields)
        else collectPredicate(right, leaf - TableScanProjection.scanCount(left), fields)
      case binary @ (Rel.Union(_, _) | Rel.Intersect(_, _, _) | Rel.Except(_, _, _)) =>
        binarySide(binary, 0, leaf).flatMap { case (side, delta) =>
          collectPredicate(side, leaf - delta, fields)
        }
      case _ => None

  /** The scan ordinal a column of `rel` reads, or `None` for a computed or barrier column. */
  private def originOf(rel: Rel, ordinal: Int, width: Int): Option[Int] = rel match
    case _: Rel.Scan => Option.when(ordinal >= 0 && ordinal < width)(ordinal)
    case Rel.Filter(input, _, _) => originOf(input, ordinal, width)
    case Rel.Project(input, spec, None) =>
      spec.lift(ordinal).flatMap { (expr, _) =>
        expr match
          case Expr.Col(source) => originOf(input, source, width)
          case _ => None
      }
    case Rel.Sort(input, _, None) => originOf(input, ordinal, width)
    case Rel.Distinct(input) => originOf(input, ordinal, width)
    case _ => None

  /**
   * A predicate for `leaf` from a filter over a computed boolean column, e.g. a SQL `WHERE`
   * lowered to `Project` computing the condition then `Filter` on it. Only a positively tested
   * condition (`= true` / `<> false`) translates; the original filter stays above the scan, so
   * anything untranslatable simply pushes nothing.
   */
  private def computedPredicate(
      input: Rel,
      column: Int,
      compare: ColumnCompare,
      leaf: Int,
      fields: Vector[ColumnField],
  ): Option[TablePredicate] =
    if !positive(compare) then None
    else
      input match
        case Rel.Project(inner, spec, None) =>
          spec.lift(column).flatMap { (expr, _) =>
            expr match
              case Expr.Col(_) => None
              case _ => translate(expr, inner, 0, leaf, fields)
          }
        case _ => None

  /**
   * Translates a boolean `Expr` over `rel`'s columns into a predicate on the target leaf's scan.
   * An `And` keeps whichever side translates (the kept side is still a necessary condition), and
   * an `Or` pushes only when every branch yields a predicate: a branch with no constraint on the
   * target scan would make the disjunction unconstrained there, so it contributes nothing instead
   * of dropping matching rows. The original filter stays above the scan for exactness.
   */
  private def translate(
      expr: Expr,
      rel: Rel,
      offset: Int,
      leaf: Int,
      fields: Vector[ColumnField],
  ): Option[TablePredicate] =
    expr match
      case Expr.Col(ordinal) => resolveRef(rel, offset, leaf, ordinal, fields)
      case Expr.Call(ColumnExpr.And(left, right), args) =>
        (
          at(args, left).flatMap(translate(_, rel, offset, leaf, fields)),
          at(args, right).flatMap(translate(_, rel, offset, leaf, fields)),
        ) match
          case (Some(lp), Some(rp)) => Some(TablePredicate.And(lp, rp))
          case (Some(found), None) => Some(found)
          case (None, Some(found)) => Some(found)
          case (None, None) => None
      case Expr.Call(ColumnExpr.Or(left, right), args) =>
        (
          at(args, left).flatMap(translate(_, rel, offset, leaf, fields)),
          at(args, right).flatMap(translate(_, rel, offset, leaf, fields)),
        ) match
          case (Some(lp), Some(rp)) => Some(TablePredicate.Or(lp, rp))
          case _ => None
      case Expr.Call(ColumnExpr.Compare(op, left, right), args) =>
        for
          leftExpr <- at(args, left)
          rightExpr <- at(args, right)
          found <- comparePredicate(op, leftExpr, rightExpr, rel, offset, leaf, fields)
        yield found
      case Expr.Call(ColumnExpr.IsNull(input), args) =>
        at(args, input).flatMap {
          case Expr.Col(ordinal) =>
            leafOrdinal(rel, offset, leaf, ordinal).flatMap(ordinal =>
              fields.lift(ordinal).map(field => TablePredicate.IsNull(field.name)),
            )
          case _ => None
        }
      case Expr.Call(ColumnExpr.Not(input), args) =>
        at(args, input).flatMap {
          case Expr.Call(ColumnExpr.IsNull(inner), innerArgs) =>
            at(innerArgs, inner).flatMap {
              case Expr.Col(ordinal) =>
                leafOrdinal(rel, offset, leaf, ordinal).flatMap(ordinal =>
                  fields.lift(ordinal).map(field => TablePredicate.IsNotNull(field.name)),
                )
              case _ => None
            }
          case _ => None
        }
      case _ => None

  private def at(args: Vector[Expr], index: Int): Option[Expr] = args.lift(index)

  /**
   * A predicate for a column reference that stands for a computed boolean expression: a `Project`
   * entry that is not a plain `Col` is translated against the project's input, so `Or`/`And` trees
   * built over intermediate compute columns still reach the scan.
   */
  private def resolveRef(
      rel: Rel,
      offset: Int,
      leaf: Int,
      ordinal: Int,
      fields: Vector[ColumnField],
  ): Option[TablePredicate] =
    rel match
      case Rel.Project(input, spec, None) =>
        spec.lift(ordinal).flatMap { (expr, _) =>
          expr match
            case Expr.Col(source) => resolveRef(input, offset, leaf, source, fields)
            case _ => translate(expr, input, offset, leaf, fields)
        }
      case Rel.Filter(input, _, _) => resolveRef(input, offset, leaf, ordinal, fields)
      case Rel.Sort(input, _, None) => resolveRef(input, offset, leaf, ordinal, fields)
      case Rel.Distinct(input) => resolveRef(input, offset, leaf, ordinal, fields)
      case Rel.Join(left, right, _, rightKey, _, outer, JoinPlace.Wide, _) =>
        (WideFields.knownRel(left), WideFields.knownRel(right)) match
          case (Some(leftFields), Some(rightFields))
              if rightKey.ordinal >= 0 && rightKey.ordinal < rightFields.size =>
            if ordinal < leftFields.size then resolveRef(left, offset, leaf, ordinal, fields)
            else if outer then None
            else
              val rightOrdinal =
                if ordinal - leftFields.size < rightKey.ordinal then ordinal - leftFields.size
                else ordinal - leftFields.size + 1
              resolveRef(
                right,
                offset + TableScanProjection.scanCount(left),
                leaf,
                rightOrdinal,
                fields,
              )
          case _ => None
      case binary @ (Rel.Union(_, _) | Rel.Intersect(_, _, _) | Rel.Except(_, _, _)) =>
        binarySide(binary, offset, leaf).flatMap { case (side, delta) =>
          resolveRef(side, offset + delta, leaf, ordinal, fields)
        }
      case _ => None

  /** One `Col` against one literal, with the operator flipped when the literal comes first. */
  private def comparePredicate(
      op: CompareOp,
      left: Expr,
      right: Expr,
      rel: Rel,
      offset: Int,
      leaf: Int,
      fields: Vector[ColumnField],
  ): Option[TablePredicate] =
    def fromColumn(
        column: Expr,
        literal: Expr,
        flipped: Boolean,
    ): Option[TablePredicate] =
      if flipped && (op == CompareOp.Like || op == CompareOp.Unlike) then None
      else
        for
          case Expr.Col(ordinal) <- Some(column)
          scanOrdinal <- leafOrdinal(rel, offset, leaf, ordinal)
          value <- Expr.literal(literal)
          predicate <- convertPredicate(
            fields,
            scanOrdinal,
            ColumnCompare(flip(op, flipped), value),
          )
        yield predicate
    (left, right) match
      case (Expr.Col(_), _) => fromColumn(left, right, flipped = false)
      case (_, Expr.Col(_)) => fromColumn(right, left, flipped = true)
      case _ => None

  private def flip(op: CompareOp, flipped: Boolean): CompareOp =
    if !flipped then op
    else
      op match
        case CompareOp.Gt => CompareOp.Lt
        case CompareOp.Ge => CompareOp.Le
        case CompareOp.Lt => CompareOp.Gt
        case CompareOp.Le => CompareOp.Ge
        case CompareOp.Eq => CompareOp.Eq
        case CompareOp.Ne => CompareOp.Ne
        // `LIKE` is not symmetric; a literal on the left is untranslatable.
        case CompareOp.Like | CompareOp.Unlike => op

  /**
   * The scan ordinal of `rel`'s column `ordinal` when it reads the target leaf, where `offset`
   * counts the scans before `rel` in tree order. Joins lay out as left fields then right fields
   * minus the right key; anything crossing a barrier resolves to nothing.
   */
  private def leafOrdinal(rel: Rel, offset: Int, leaf: Int, ordinal: Int): Option[Int] =
    rel match
      case _: Rel.Scan => Option.when(offset == leaf && ordinal >= 0)(ordinal)
      case Rel.Filter(input, _, _) => leafOrdinal(input, offset, leaf, ordinal)
      case Rel.Project(input, spec, None) =>
        spec.lift(ordinal).flatMap { (expr, _) =>
          expr match
            case Expr.Col(source) => leafOrdinal(input, offset, leaf, source)
            case _ => None
        }
      case Rel.Sort(input, _, None) => leafOrdinal(input, offset, leaf, ordinal)
      case Rel.Distinct(input) => leafOrdinal(input, offset, leaf, ordinal)
      case Rel.Join(left, right, _, rightKey, _, outer, JoinPlace.Wide, _) =>
        (WideFields.knownRel(left), WideFields.knownRel(right)) match
          case (Some(leftFields), Some(rightFields))
              if rightKey.ordinal >= 0 && rightKey.ordinal < rightFields.size =>
            if ordinal < leftFields.size then leafOrdinal(left, offset, leaf, ordinal)
            else if outer then None
            else
              val rightOrdinal =
                if ordinal - leftFields.size < rightKey.ordinal then ordinal - leftFields.size
                else ordinal - leftFields.size + 1
              leafOrdinal(right, offset + TableScanProjection.scanCount(left), leaf, rightOrdinal)
          case _ => None
      case binary @ (Rel.Union(_, _) | Rel.Intersect(_, _, _) | Rel.Except(_, _, _)) =>
        binarySide(binary, offset, leaf).flatMap { case (side, delta) =>
          leafOrdinal(side, offset + delta, leaf, ordinal)
        }
      case _ => None

  private def convertPredicate(
      fields: Vector[ColumnField],
      ordinal: Int,
      compare: ColumnCompare,
  ): Option[TablePredicate] =
    // A `NOT LIKE` pattern with a leading `%` is a substring test that passes almost every
    // row and cannot prune row groups or dictionaries by bounds, so evaluating it as a hint
    // inside the scan and again above it costs more than the post-scan filter alone. Prefix and
    // suffix patterns can still prune, so only the leading-wildcard form is gated.
    val unprunableNotLike = compare.op == CompareOp.Unlike && (compare.literal match
      case ColumnLiteral.Utf8(pattern) => pattern.startsWith("%")
      case _ => false)
    if unprunableNotLike then None else convertCompare(fields, ordinal, compare)

  /** `compare` on scan column `ordinal` as a source predicate, when it has one. */
  private[execution] def convertCompare(
      fields: Vector[ColumnField],
      ordinal: Int,
      compare: ColumnCompare,
  ): Option[TablePredicate] =
    fields.lift(ordinal).flatMap { field =>
      val exact =
        if compare.allows(field.kind) then Some(compare)
        else widenInteger(field.kind, compare).filter(_.allows(field.kind))
      exact.flatMap { allowed =>
        val op = convertOp(allowed.op)
        val literal = allowed.literal
        val absence = literal == ColumnLiteral.Bool(false) && allowed.op == CompareOp.Ne &&
          field.kind != ColumnKind.Bool
        if absence then None
        else if allowed.op == CompareOp.Eq && WideMembers.accepts(literal) then
          val values = members(literal).flatMap(convertLiteral(_)).distinct
          // Longer lists cost a scan more than they drop.
          if values.sizeIs > MostMembers then None
          else
            values
              .map[TablePredicate](TablePredicate.Compare(field.name, op, _))
              .reduceLeftOption(TablePredicate.Or(_, _))
        else convertLiteral(literal).map(value => TablePredicate.Compare(field.name, op, value))
      }
    }

  /**
   * A comparison of a long or decimal column with an integer literal, as the literal in the
   * column's own kind. The engine compares the two by widening the integer to the column's kind,
   * so an exact scan needs that literal; one that does not fit a long decimal or int is left to
   * the filter above the scan instead.
   */
  private[execution] def widenInteger(
      kind: ColumnKind,
      compare: ColumnCompare,
  ): Option[ColumnCompare] =
    compare.op match
      case CompareOp.Gt | CompareOp.Ge | CompareOp.Lt | CompareOp.Le | CompareOp.Eq |
          CompareOp.Ne =>
        compare.literal match
          case ColumnLiteral.Int32(value) => widenLong(kind, compare.op, value.toLong)
          case ColumnLiteral.Int64(value) => widenLong(kind, compare.op, value)
          case _ => None
      case CompareOp.Like | CompareOp.Unlike => None

  private def widenLong(
      kind: ColumnKind,
      op: CompareOp,
      value: Long,
  ): Option[ColumnCompare] =
    kind match
      case ColumnKind.Int64 => Some(ColumnCompare(op, ColumnLiteral.Int64(value)))
      case ColumnKind.Int32 if value >= Int.MinValue && value <= Int.MaxValue =>
        Some(ColumnCompare(op, ColumnLiteral.Int32(value.toInt)))
      case ColumnKind.Decimal(precision, scale) =>
        val scaled =
          try Some(Math.multiplyExact(value, DecimalRules.pow10(scale)))
          catch case _: ArithmeticException => None
        scaled.flatMap { unscaled =>
          val digits = math.max(scale, java.lang.Long.toString(unscaled).stripPrefix("-").length)
          if DecimalRules.fits(unscaled, precision) then
            Some(ColumnCompare(op, ColumnLiteral.Decimal(precision, scale, unscaled)))
          else if digits <= Decimal38.MaxPrecision && DecimalRules.fits(unscaled, digits) then
            Some(ColumnCompare(op, ColumnLiteral.Decimal(digits, scale, unscaled)))
          else None
        }
      case _ => None

  private val MostMembers = 32

  /** The values of a list this scan may test one by one, or none. */
  private def members(literal: ColumnLiteral): Vector[ColumnLiteral] = literal match
    case ColumnLiteral.Int32s(values) => values.map(ColumnLiteral.Int32(_))
    case ColumnLiteral.Int64s(values) => values.map(ColumnLiteral.Int64(_))
    case ColumnLiteral.Utf8s(values) => values.map(ColumnLiteral.Utf8(_))
    case ColumnLiteral.Dates(values) => values.map(ColumnLiteral.Date(_))
    case ColumnLiteral.Timestamps(values) => values.map(ColumnLiteral.Timestamp(_))
    case ColumnLiteral.Decimals(precision, scale, values) =>
      values.map(ColumnLiteral.Decimal(precision, scale, _))
    case _ => Vector.empty[ColumnLiteral]

  /** True for the two ways a plan keeps the rows whose computed flag is true. */
  private[execution] def positive(compare: ColumnCompare): Boolean = compare match
    case ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)) => true
    case ColumnCompare(CompareOp.Ne, ColumnLiteral.Bool(false)) => true
    case _ => false

  private def convertOp(op: CompareOp): TableCompareOp = op match
    case CompareOp.Gt => TableCompareOp.Gt
    case CompareOp.Ge => TableCompareOp.Ge
    case CompareOp.Lt => TableCompareOp.Lt
    case CompareOp.Le => TableCompareOp.Le
    case CompareOp.Eq => TableCompareOp.Eq
    case CompareOp.Ne => TableCompareOp.Ne
    case CompareOp.Like => TableCompareOp.Like
    case CompareOp.Unlike => TableCompareOp.Unlike

  private def convertLiteral(literal: ColumnLiteral): Option[Cell] = literal match
    case ColumnLiteral.Int32(value) => Some(Cell.Int32(value))
    case ColumnLiteral.Int64(value) => Some(Cell.Int64(value))
    case ColumnLiteral.Float64(value) => Some(Cell.Float64(value))
    case ColumnLiteral.Float32(value) => Some(Cell.Float32(value))
    case ColumnLiteral.Bool(value) => Some(Cell.Bool(value))
    case ColumnLiteral.Utf8(value) => Some(Cell.Utf8(value))
    case ColumnLiteral.Date(days) => Some(Cell.Date(days))
    case ColumnLiteral.Timestamp(micros) => Some(Cell.Timestamp(micros))
    case ColumnLiteral.Time(micros) => Some(Cell.Time(micros))
    case ColumnLiteral.Binary(value) => Some(Cell.Binary(value))
    case ColumnLiteral.Uuid(msb, lsb) => Some(Cell.Uuid(msb, lsb))
    case ColumnLiteral.Decimal(precision, scale, value) =>
      Some(Cell.Decimal(precision, scale, value))
    case _ => None
