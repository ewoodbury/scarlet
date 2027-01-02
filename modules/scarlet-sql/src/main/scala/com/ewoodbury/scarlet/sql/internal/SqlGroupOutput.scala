package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.*

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * The output shape of a grouped select: each select slot becomes a `Piece`, then the pieces are
 * bound onto the grouped frame as average, ratio, scaled, share, derived-key, and literal columns.
 * Split out of [[SqlGroup]]; the pieces and the `AggAt` they read stay in that object.
 */
private[sql] object SqlGroupOutput:

  private[sql] def outputPieces(
      slots: List[SqlGroup.Slot],
      bounds: List[SqlGroup.Bound],
      aligned: List[(Measure, Int)],
      at: SqlGroup.AggAt,
      fields: Vector[ColumnField],
      positions: Map[Int, Int],
      derived: Map[Int, SqlGroupingSets.DerivedKey],
      derivedNames: Map[Int, String],
  ): (List[SqlGroup.Piece], Set[Int]) =
    val (piecesRev, left, _, _, explicit) =
      slots.foldLeft((List.empty[SqlGroup.Piece], bounds, aligned, 0, Set.empty[Int])) {
        case ((acc, pending, rest, avgs, explicit), SqlGroup.Slot.Key(index, item)) =>
          val piece = derived.get(index) match
            case Some(key) =>
              SqlGroup.Piece.Derived(key, SqlGroup.aliasOf(item).getOrElse(derivedNames(index)))
            case None =>
              val at = positions(index)
              SqlGroup.Piece.Col(
                at,
                SqlGroup
                  .aliasOf(item)
                  .getOrElse(fields.lift(at).map(_.name).getOrElse(SqlGroup.refused())),
              )
          (
            piece :: acc,
            pending,
            rest,
            avgs,
            if SqlGroup.aliasOf(item).isDefined then explicit + acc.length else explicit,
          )
        case ((acc, pending, rest, avgs, explicit), SqlGroup.Slot.Null(kind, label, source)) =>
          (SqlGroup.Piece.Null(kind, label, source) :: acc, pending, rest, avgs, explicit)
        case ((acc, pending, rest, avgs, explicit), SqlGroup.Slot.Const(expr, label)) =>
          (SqlGroup.Piece.Lit(expr, label) :: acc, pending, rest, avgs, explicit)
        case ((acc, bound :: pending, rest, avgs, explicit), SqlGroup.Slot.Agg(_)) =>
          val (piece, leftMeasures, nextAvgs, isExplicit) =
            aggregatePiece(bound, rest, avgs, at, fields)
          (
            piece :: acc,
            pending,
            leftMeasures,
            nextAvgs,
            if isExplicit then explicit + acc.length else explicit,
          )
        case ((_, Nil, _, _, _), SqlGroup.Slot.Agg(_)) => SqlGroup.refused()
        case (
              (acc, leftBound :: rightBound :: pending, rest, avgs, explicit),
              SqlGroup.Slot.Quotient(alias, _, _),
            ) =>
          val piece = quotientPiece(leftBound, rightBound, alias)
          (
            piece :: acc,
            pending,
            rest,
            avgs,
            if alias.isDefined then explicit + acc.length else explicit,
          )
        case ((_, _, _, _, _), SqlGroup.Slot.Quotient(_, _, _)) => SqlGroup.refused()
        case ((acc, pending, rest, avgs, explicit), SqlGroup.Slot.Formula(formula, alias)) =>
          val (piece, leftBounds) = formulaPiece(formula, alias, pending)
          (
            piece :: acc,
            leftBounds,
            rest,
            avgs,
            if alias.isDefined then explicit + acc.length else explicit,
          )
      }
    if left.nonEmpty then SqlGroup.refused()
    (piecesRev.reverse, explicit)

  private def formulaPiece(
      formula: SqlFormula.Formula,
      alias: Option[String],
      pending: List[SqlGroup.Bound],
  ): (SqlGroup.Piece, List[SqlGroup.Bound]) =
    val label = alias.getOrElse("value")
    formula match
      case SqlFormula.Formula.Over(_, divisor) =>
        pending match
          case bound :: rest =>
            (SqlGroup.Piece.Scaled(sourceOf(bound), divisor, true, label), rest)
          case Nil => SqlGroup.refused()
      case SqlFormula.Formula.Times(_, factor) =>
        pending match
          case bound :: rest =>
            (SqlGroup.Piece.Scaled(sourceOf(bound), factor, false, label), rest)
          case Nil => SqlGroup.refused()
      case SqlFormula.Formula.Share(_, _, factor) =>
        pending match
          case numer :: denom :: rest =>
            (SqlGroup.Piece.Share(sourceOf(numer), sourceOf(denom), factor, label), rest)
          case _ => SqlGroup.refused()

  private def sourceOf(bound: SqlGroup.Bound): Int = bound.kind match
    case SqlConvert.Aggregate.Of("sum", _) => bound.source.getOrElse(SqlGroup.refused())
    case _ => SqlGroup.refused()

  private def quotientPiece(
      left: SqlGroup.Bound,
      right: SqlGroup.Bound,
      alias: Option[String],
  ): SqlGroup.Piece =
    (left.kind, right.kind) match
      case (SqlConvert.Aggregate.Of("sum", _), SqlConvert.Aggregate.Of("sum", _)) =>
        val leftSource = left.source.getOrElse(SqlGroup.refused())
        val rightSource = right.source.getOrElse(SqlGroup.refused())
        SqlGroup.Piece.Quotient(leftSource, rightSource, alias.getOrElse("share"))
      case _ => SqlGroup.refused()

  private def aggregatePiece(
      bound: SqlGroup.Bound,
      rest: List[(Measure, Int)],
      avgs: Int,
      at: SqlGroup.AggAt,
      fields: Vector[ColumnField],
  ): (SqlGroup.Piece, List[(Measure, Int)], Int, Boolean) =
    val result = bound.kind match
      case SqlConvert.Aggregate.Count =>
        (SqlGroup.Piece.Col(at.countAt, bound.alias.getOrElse("count")), rest, avgs)
      case SqlConvert.Aggregate.Present(_) =>
        val (ordinal, left) = takeOf(rest, "present", bound.source.getOrElse(SqlGroup.refused()))
        (SqlGroup.Piece.Col(ordinal, bound.alias.getOrElse("count")), left, avgs)
      case SqlConvert.Aggregate.Of(name, _) =>
        val (ordinal, left) =
          if name == "sum" then takeOf(rest, name, bound.source.getOrElse(SqlGroup.refused()))
          else take(rest, name)
        val column = fields.lift(ordinal).map(_.name).getOrElse(name)
        (SqlGroup.Piece.Col(ordinal, bound.alias.getOrElse(column)), left, avgs)
      case SqlConvert.Aggregate.Distinct(_) =>
        val (ordinal, left) = take(rest, "distinct")
        val column = fields.lift(ordinal).map(_.name).getOrElse("distinct")
        (SqlGroup.Piece.Col(ordinal, bound.alias.getOrElse(column)), left, avgs)
      case SqlConvert.Aggregate.Pick(name, _, _) =>
        val stem = SqlConvert.pickKind(name).map(SqlConvert.pickLabel).getOrElse(name)
        val (ordinal, left) = take(rest, stem)
        val column = fields.lift(ordinal).map(_.name).getOrElse(stem)
        (SqlGroup.Piece.Col(ordinal, bound.alias.getOrElse(column)), left, avgs)
      case SqlConvert.Aggregate.Spread(_, sample, root) =>
        val stem = SqlConvert.spreadLabel(sample, root)
        val (ordinal, left) = take(rest, stem)
        val column = fields.lift(ordinal).map(_.name).getOrElse(stem)
        (SqlGroup.Piece.Col(ordinal, bound.alias.getOrElse(column)), left, avgs)
      case SqlConvert.Aggregate.StringAgg(_, _, _) =>
        val (ordinal, left) = take(rest, "string_agg")
        val column = fields.lift(ordinal).map(_.name).getOrElse("string_agg")
        (SqlGroup.Piece.Col(ordinal, bound.alias.getOrElse(column)), left, avgs)
      case SqlConvert.Aggregate.Quantile(name, _, _, _, _) =>
        val (ordinal, left) = take(rest, name)
        val column = fields.lift(ordinal).map(_.name).getOrElse(name)
        (SqlGroup.Piece.Col(ordinal, bound.alias.getOrElse(column)), left, avgs)
      case SqlConvert.Aggregate.Avg(_) =>
        val source = bound.source.getOrElse(SqlGroup.refused())
        val label = bound.alias.getOrElse(if avgs == 0 then "avg" else s"avg${avgs + 1}")
        (SqlGroup.Piece.Avg(source, label), rest, avgs + 1)
    (result._1, result._2, result._3, bound.alias.isDefined)

  /** The `stem` measure of this source, not one an average ahead of it asked for. */
  private def takeOf(
      rest: List[(Measure, Int)],
      stem: String,
      source: Int,
  ): (Int, List[(Measure, Int)]) =
    takeAt(rest, stem)(measure => SqlGroup.baseOf(measure) == stem && measure.source == source)

  private def take(rest: List[(Measure, Int)], stem: String): (Int, List[(Measure, Int)]) =
    takeAt(rest, stem)(SqlGroup.baseOf(_) == stem)

  private def takeAt(rest: List[(Measure, Int)], stem: String)(
      wanted: Measure => Boolean,
  ): (Int, List[(Measure, Int)]) =
    val index = rest.indexWhere((measure, _) => wanted(measure))
    if index < 0 then throw ScarletFailure.user(s"a group did not emit $stem")
    rest.splitAt(index) match
      case (prefix, (_, ordinal) :: tail) => (ordinal, prefix ++ tail)
      case _ => throw ScarletFailure.user(s"a group did not emit $stem")

  private[sql] def attachAvgs(
      frame: SqlConvert.Frame,
      pieces: List[SqlGroup.Piece],
      at: SqlGroup.AggAt,
      lows: Map[Int, Int],
      grouped: Boolean,
      explicit: Set[Int] = Set.empty,
  ): (SqlConvert.Frame, Vector[(Int, String)], SqlGroup.AggAt) =
    val (updated, divs) = pieces.foldLeft((frame, Map.empty[Int, Int])) {
      case ((current, found), SqlGroup.Piece.Avg(source, _)) if !found.contains(source) =>
        val sumAt = at.sum.getOrElse(
          source,
          throw ScarletFailure.user("a group did not emit sum"),
        )
        val presentAt = at.present.getOrElse(
          source,
          throw ScarletFailure.user("a group did not emit present"),
        )
        val lowAt = lows
          .get(source)
          .map(low => at.sum.getOrElse(low, throw ScarletFailure.user("a group did not emit sum")))
        val (divided, divOrdinal) = averageColumn(current, sumAt, lowAt, presentAt, grouped)
        (divided, found.updated(source, divOrdinal))
      case ((current, found), _) => (current, found)
    }
    val (withRatios, ratioAtRev, litKeysRev) =
      pieces.foldLeft((updated, List.empty[Int], List.empty[(String, Int, Option[Int])])) {
        case ((current, acc, lits), SqlGroup.Piece.Quotient(left, right, _)) =>
          val (next, ordinal) = ratioColumn(current, left, right, at)
          (next, ordinal :: acc, lits)
        case ((current, acc, lits), SqlGroup.Piece.Scaled(source, literal, divide, _)) =>
          val (next, ordinal) = scaleColumn(current, source, literal, divide, at)
          (next, ordinal :: acc, lits)
        case ((current, acc, lits), SqlGroup.Piece.Share(numer, denom, factor, _)) =>
          val (next, ordinal) = shareColumn(current, numer, denom, factor, at)
          (next, ordinal :: acc, lits)
        case ((current, acc, lits), SqlGroup.Piece.Null(kind, label, source)) =>
          val (next, ordinal) = SqlGroupingSets.nullColumn(current, kind)
          (next, ordinal :: acc, (label, ordinal, Some(source)) :: lits)
        case ((current, acc, lits), SqlGroup.Piece.Derived(key, _)) =>
          val (next, ordinal) = derivedColumn(current, key)
          (next, ordinal :: acc, lits)
        case ((current, acc, lits), SqlGroup.Piece.Lit(expr, label)) =>
          val (next, ordinal) = SqlExpr.side(expr, current)
          (next, ordinal :: acc, (label, ordinal, None) :: lits)
        case ((current, acc, lits), _) => (current, acc, lits)
      }
    val (spec, _, explicitOrdinals) = pieces.zipWithIndex
      .foldLeft((Vector.empty[(Int, String)], ratioAtRev.reverse, Set.empty[Int])) {
        case (state, (piece, index)) =>
          val (built, pending, explicitOrdinals) = state
          val nextExplicit = (ordinal: Int) =>
            if explicit.contains(index) then explicitOrdinals + ordinal else explicitOrdinals
          piece match
            case SqlGroup.Piece.Col(ordinal, name) =>
              (built :+ (ordinal, name), pending, nextExplicit(ordinal))
            case SqlGroup.Piece.Null(_, name, _) =>
              pending match
                case ordinal :: tail => (built :+ (ordinal, name), tail, nextExplicit(ordinal))
                case Nil => throw ScarletFailure.user("a group did not emit a null key")
            case SqlGroup.Piece.Lit(_, name) =>
              pending match
                case ordinal :: tail => (built :+ (ordinal, name), tail, nextExplicit(ordinal))
                case Nil =>
                  throw ScarletFailure.user("a group did not emit a constant key")
            case SqlGroup.Piece.Avg(source, name) =>
              val ordinal = divs.getOrElse(
                source,
                throw ScarletFailure.user("a group did not emit sum"),
              )
              (built :+ (ordinal, name), pending, nextExplicit(ordinal))
            case SqlGroup.Piece.Quotient(_, _, name) =>
              pending match
                case ordinal :: tail => (built :+ (ordinal, name), tail, nextExplicit(ordinal))
                case Nil =>
                  throw ScarletFailure.user("a group did not emit sum")
            case SqlGroup.Piece.Scaled(_, _, _, name) =>
              pending match
                case ordinal :: tail => (built :+ (ordinal, name), tail, nextExplicit(ordinal))
                case Nil =>
                  throw ScarletFailure.user("a group did not emit sum")
            case SqlGroup.Piece.Share(_, _, _, name) =>
              pending match
                case ordinal :: tail => (built :+ (ordinal, name), tail, nextExplicit(ordinal))
                case Nil =>
                  throw ScarletFailure.user("a group did not emit sum")
            case SqlGroup.Piece.Derived(_, name) =>
              pending match
                case ordinal :: tail => (built :+ (ordinal, name), tail, nextExplicit(ordinal))
                case Nil => throw ScarletFailure.user("a group did not emit a derived key")
      }
    val nulls = litKeysRev.collect { case (_, ordinal, Some(source)) => source -> ordinal }
    val keys = at.keys ++ litKeysRev.reverse.map((label, ordinal, _) => (label, ordinal))
    (
      withRatios,
      SqlConvert.uniqueNames(spec, explicitOrdinals),
      at.copy(keys = keys, places = at.places ++ nulls),
    )

  /**
   * A grouped decimal average divides the exact sum once. An ungrouped average still casts the sum
   * to double and then divides, which is the digit DuckDB returns for `SELECT avg(decimal)`.
   * DuckDB's `GROUP BY` average is the closer one.
   */
  private def averageColumn(
      frame: SqlConvert.Frame,
      sumAt: Int,
      lowAt: Option[Int],
      presentAt: Int,
      grouped: Boolean,
  ): (SqlConvert.Frame, Int) = lowAt match
    case None if grouped && decimalSum(frame, sumAt) =>
      frame.bind(ColumnExpr.Mean(sumAt, presentAt))
    case None => floatDiv(frame, sumAt, presentAt)
    case Some(low) =>
      val (withHigh, highAt) = frame.bind(ColumnExpr.Cast(sumAt, ColumnKind.Float64))
      val (withUnit, unitAt) = withHigh.bind(ColumnExpr.Lit(ColumnLiteral.Float64(HalfUnit)))
      val (scaled, scaledAt) = withUnit.bind(ColumnExpr.Mul(highAt, unitAt))
      val (withLow, castLow) = scaled.bind(ColumnExpr.Cast(low, ColumnKind.Float64))
      val (added, sum) = withLow.bind(ColumnExpr.Add(scaledAt, castLow))
      floatDiv(added, sum, presentAt)

  /** What one unit of the high half of a long is worth. */
  private val HalfUnit = 4294967296.0

  private def decimalSum(frame: SqlConvert.Frame, ordinal: Int): Boolean =
    SqlConvert.kindAt(frame, ordinal) match
      case ColumnKind.Decimal(_, _) => true
      case ColumnKind.Unsupported(_) | _: ColumnKind.Nested | ColumnKind.Int32 | ColumnKind.Int64 |
          ColumnKind.Float32 | ColumnKind.Float64 | ColumnKind.Bool | ColumnKind.Utf8 |
          ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary |
          ColumnKind.Uuid =>
        false

  private def floatDiv(frame: SqlConvert.Frame, left: Int, right: Int): (SqlConvert.Frame, Int) =
    val (castLeft, leftOrdinal) = frame.bind(ColumnExpr.Cast(left, ColumnKind.Float64))
    val (castRight, rightOrdinal) = castLeft.bind(ColumnExpr.Cast(right, ColumnKind.Float64))
    castRight.bind(ColumnExpr.Div(leftOrdinal, rightOrdinal))

  private def ratioColumn(
      frame: SqlConvert.Frame,
      left: Int,
      right: Int,
      at: SqlGroup.AggAt,
  ): (SqlConvert.Frame, Int) =
    val leftSum = at.sum.getOrElse(
      left,
      throw ScarletFailure.user("a group did not emit sum"),
    )
    val rightSum = at.sum.getOrElse(
      right,
      throw ScarletFailure.user("a group did not emit sum"),
    )
    floatDiv(frame, leftSum, rightSum)

  /** `sum * literal` stays decimal. `sum / literal` is a float. */
  private def scaleColumn(
      frame: SqlConvert.Frame,
      source: Int,
      literal: Expression,
      divide: Boolean,
      at: SqlGroup.AggAt,
  ): (SqlConvert.Frame, Int) =
    val sumAt = at.sum.getOrElse(
      source,
      throw ScarletFailure.user("a group did not emit sum"),
    )
    val (withLit, litAt) =
      if divide then SqlExpr.side(literal, frame) else SqlExpr.factorSide(literal, frame)
    if divide then floatDiv(withLit, sumAt, litAt)
    else withLit.bind(ColumnExpr.Mul(sumAt, litAt))

  /** `(literal * left sum) / right sum`. The product stays decimal and the quotient is a float. */
  private def shareColumn(
      frame: SqlConvert.Frame,
      numer: Int,
      denom: Int,
      factor: Expression,
      at: SqlGroup.AggAt,
  ): (SqlConvert.Frame, Int) =
    val left = at.sum.getOrElse(
      numer,
      throw ScarletFailure.user("a group did not emit sum"),
    )
    val right = at.sum.getOrElse(
      denom,
      throw ScarletFailure.user("a group did not emit sum"),
    )
    val (withLit, litAt) = SqlExpr.factorSide(factor, frame)
    val (product, prodAt) = withLit.bind(ColumnExpr.Mul(left, litAt))
    floatDiv(product, prodAt, right)

  /** Recompute a derived key from the grouped base column, with the same literal typing. */
  private def derivedColumn(
      frame: SqlConvert.Frame,
      key: SqlGroupingSets.DerivedKey,
  ): (SqlConvert.Frame, Int) =
    val (withLit, litAt) = frame.bind(ColumnExpr.Lit(SqlExpr.intLiteral(key.literal)))
    val expr =
      if key.baseFirst then
        key.op match
          case "add" => ColumnExpr.Add(key.base, litAt)
          case "sub" => ColumnExpr.Sub(key.base, litAt)
          case "mul" => ColumnExpr.Mul(key.base, litAt)
          case "div" => ColumnExpr.Div(key.base, litAt)
          case _ => SqlGroup.refused()
      else
        key.op match
          case "add" => ColumnExpr.Add(litAt, key.base)
          case "sub" => ColumnExpr.Sub(litAt, key.base)
          case "mul" => ColumnExpr.Mul(litAt, key.base)
          case "div" => ColumnExpr.Div(litAt, key.base)
          case _ => SqlGroup.refused()
    withLit.bind(expr)
