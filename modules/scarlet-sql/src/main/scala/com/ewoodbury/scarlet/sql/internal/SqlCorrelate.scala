package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.schema.{Column, Table}
import net.sf.jsqlparser.statement.select.{ParenthesedSelect, PlainSelect}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Equality correlation for one outer column.
 *
 * The inner rows are grouped by that key and joined back. A scalar with no inner row is null. Two
 * or more inner rows for an outer key fail the query. `IN` joins on the correlation and keeps the
 * row when the selected key matches. Keys are an int, a long, or a decimal of the same precision
 * and scale.
 */
private[sql] object SqlCorrelate:

  /** A correlated scalar column, or [[None]] when the subquery does not see the outer row. */
  def place(
      select: ParenthesedSelect,
      frame: SqlConvert.Frame,
  ): Option[(SqlConvert.Frame, Int)] =
    val plain = select.getPlainSelect
    if plain == null || plain.getFromItem == null || SqlFrom.hasJoins(plain) then None
    else
      plain.getFromItem match
        case _: Table =>
          val inner = SqlConvert.bind(frame.tables, plain.getFromItem)
          if !references(plain, frame, inner) then None
          else Some(attached(plain, frame, inner))
        case _ => None

  /**
   * A correlated scalar compared with `ordinal`. [[None]] when the subquery is not correlated.
   */
  def compare(
      expr: Expression,
      frame: SqlConvert.Frame,
      ordinal: Int,
      op: CompareOp,
  ): Option[SqlConvert.Frame] =
    SqlConvert.unwrap(expr) match
      case select: ParenthesedSelect =>
        place(select, frame).map { (placed, valueAt) =>
          val (marked, flag) = placed.bind(ColumnExpr.Compare(op, ordinal, valueAt))
          marked.filter(flag, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
        }
      case _ => None

  /**
   * Correlated `IN` and `NOT IN`. When the equality is not the selected key, that key is compared
   * after the join. A null selected value poisons only outer rows that join it. A null on the
   * equality key itself never joins, so it does not poison other rows.
   */
  def membership(
      frame: SqlConvert.Frame,
      filtered: SqlConvert.Frame,
      outerColumn: Int,
      selected: Int,
      outerKey: Int,
      innerKey: Int,
      isNot: Boolean,
  ): SqlConvert.Frame =
    if !sameKind(SqlConvert.kindAt(frame, outerKey), SqlConvert.kindAt(filtered, innerKey)) then
      mismatch()
    val pairs = pairRows(filtered.rows, innerKey, selected)
    val joined = SqlRel.join(frame.rows, pairs, outerKey, 0)
    val width = SqlConvert.schema(frame).size
    val compared =
      joined.compute(ColumnExpr.Compare(CompareOp.Eq, outerColumn, width), "inEq")
    val hits = compared
      .filterColumn(width + 1, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
      .projectColumns(SqlConvert.outerSpec(frame))
    if isNot then
      val open = frame.rows
        .projectColumns(SqlConvert.outerSpec(frame))
        .except(hits, all = true)
        .except(nullKeys(frame, filtered.rows, outerKey, innerKey, selected), all = true)
      val unknown =
        nullCompared(frame, filtered.rows, outerColumn, outerKey, innerKey)
      frame.copy(rows = open.except(unknown, all = true))
    else frame.copy(rows = hits)

  /**
   * Correlated `IN` and `NOT IN` as a boolean column, one row per outer row. The filtered inner
   * rows are grouped by the correlation key once for the row count and the present count, and once
   * by `(correlation, selected)` pairs for the match. Both summaries left-join onto the outer
   * rows: a pair joins only when both keys match, and a pair is unique on both, so the second join
   * still emits one row per outer row. The value is true on a match, unknown when the linked set
   * is non-empty and the outer value is null or the set holds a null, and false otherwise;
   * `NOT IN` negates it, keeping unknown unknown.
   */
  def membershipBool(
      frame: SqlConvert.Frame,
      filtered: SqlConvert.Frame,
      outerColumn: Int,
      selected: Int,
      outerKey: Int,
      innerKey: Int,
      isNot: Boolean,
  ): (SqlConvert.Frame, Int) =
    SqlFrom.requireJoinKey(
      SqlConvert.kindAt(frame, outerKey),
      SqlConvert.kindAt(filtered, innerKey),
    )
    SqlFrom.requireJoinKey(
      SqlConvert.kindAt(frame, outerColumn),
      SqlConvert.kindAt(filtered, selected),
    )
    val width = SqlConvert.schema(frame).size
    val stats =
      filtered.rows
        .groupColumns(Vector(innerKey), Vector(Measure.Present(selected)))
        .projectColumns(Vector((0, "link"), (1, "inCount"), (2, "inPresent")))
    val withStats = SqlRel.leftJoin(frame.rows, stats, Vector(outerKey), Vector(0))
    val countAt = width
    val presentAt = width + 1
    val base = frame.copy(rows = withStats)
    val (counted, countNull) = base.bind(ColumnExpr.IsNull(countAt))
    val (first, hasAny) = counted.bind(ColumnExpr.Not(countNull))
    val (second, poison) = first.bind(ColumnExpr.Compare(CompareOp.Gt, countAt, presentAt))
    val (third, matched) =
      if innerKey == selected then (second, hasAny)
      else
        val pairs = alignedPairs(filtered.rows, innerKey, selected, frame, outerColumn)
        val joined =
          SqlRel.leftJoin(
            second.rows,
            pairs,
            Vector(outerKey, outerColumn),
            Vector(0, 1),
          )
        val (withPair, pairNull) =
          second
            .copy(rows = joined)
            .bind(ColumnExpr.IsNull(SqlConvert.fieldsOf(joined).size - 1))
        withPair.bind(ColumnExpr.Not(pairNull))
    val (fourth, xNull) = third.bind(ColumnExpr.IsNull(outerColumn))
    val (fifth, unknown) = SqlParams.unknownBool(fourth)
    val (poisoned, undecidedSide) = fifth.bind(ColumnExpr.Or(xNull, poison))
    val (sixth, undecided) = poisoned.bind(ColumnExpr.And(hasAny, undecidedSide))
    val (seventh, maybe) = sixth.bind(ColumnExpr.And(undecided, unknown))
    val (eighth, flag) = seventh.bind(ColumnExpr.Or(matched, maybe))
    if isNot then eighth.bind(ColumnExpr.Not(flag)) else (eighth, flag)

  /** Distinct `(correlation, selected)` pairs, with the selected column cast to the outer kind. */
  private def alignedPairs(
      rows: Dataset[Row],
      innerKey: Int,
      selected: Int,
      frame: SqlConvert.Frame,
      outerColumn: Int,
  ): Dataset[Row] =
    val pairs = pairRows(rows, innerKey, selected)
    val kind = SqlConvert.kindAt(frame, outerColumn)
    if SqlConvert.fieldsOf(pairs).lift(1).exists(_.kind != kind) then
      val casted = SqlRel.compute(pairs, ColumnExpr.Cast(1, kind), "n#cast")
      casted.projectColumns(Vector((0, "k"), (2, "n")))
    else pairs

  /** Distinct `(correlation, selected)` pairs. One column is grouped once and projected twice. */
  private def pairRows(
      rows: Dataset[Row],
      innerKey: Int,
      selected: Int,
  ): Dataset[Row] =
    val grouped =
      if innerKey == selected then
        rows.groupColumns(Vector(innerKey), Vector(Measure.Min(selected)))
      else rows.groupColumns(Vector(innerKey, selected), Vector(Measure.Min(selected)))
    val valueAt = if innerKey == selected then named(grouped, "min") else 1
    grouped.projectColumns(Vector((0, "k"), (valueAt, "n")))

  /** The rows whose `ordinal` is null, flagged through a computed `IsNull` column. */
  private def nullRows(rows: Dataset[Row], ordinal: Int, name: String): Dataset[Row] =
    val flagged = rows.compute(ColumnExpr.IsNull(ordinal), name)
    flagged.filterColumn(
      widthOf(flagged) - 1,
      ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)),
    )

  /** Outer rows whose correlation key joins a null selected value. */
  private def nullKeys(
      frame: SqlConvert.Frame,
      rows: Dataset[Row],
      outerKey: Int,
      innerKey: Int,
      selected: Int,
  ): Dataset[Row] =
    val keys = nullRows(rows, selected, "inNull")
      .groupColumns(innerKey, innerKey)
      .projectColumns(Vector((0, "poison")))
    SqlRel.join(frame.rows, keys, outerKey, 0).projectColumns(SqlConvert.outerSpec(frame))

  /**
   * A null outer value compared with a non-empty inner list is unknown. An empty list, including a
   * null correlation key, keeps the outer row.
   */
  private def nullCompared(
      frame: SqlConvert.Frame,
      rows: Dataset[Row],
      outerColumn: Int,
      outerKey: Int,
      innerKey: Int,
  ): Dataset[Row] =
    val nulls = nullRows(frame.rows, outerColumn, "inNull")
    val keys = rows.groupColumns(innerKey, innerKey).projectColumns(Vector((0, "k")))
    SqlRel.join(nulls, keys, outerKey, 0).projectColumns(SqlConvert.outerSpec(frame))

  private def attached(
      plain: PlainSelect,
      frame: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    SqlClauses.refuseGroupedTail(plain)
    val (outerKey, innerKey, local) = SqlFrom.correlationLink(plain.getWhere, frame, inner)
    if !sameKind(SqlConvert.kindAt(frame, outerKey), SqlConvert.kindAt(inner, innerKey)) then
      mismatch()
    val expr = single(plain)
    if SqlFrom.mentionsOuter(expr, frame, inner) then refuse()
    aggregateOf(expr, inner) match
      case Some(call) => attachedAggregate(frame, inner, outerKey, innerKey, local, call)
      case None =>
        val (valued, valueAt) = SqlExpr.side(expr, inner)
        val filtered = local.foldLeft(valued)((current, part) => SqlPred.predicate(part, current))
        val grouped =
          filtered.rows.groupColumns(Vector(innerKey), Vector(Measure.Min(valueAt)))
        refuseMany(frame, grouped, outerKey)
        joinValue(frame, outerKey, grouped, named(grouped, "min"))

  /**
   * A correlated aggregate over one inner column. `count(*)` reads the emitted row count; the
   * other aggregates group by the correlation key and take their measure. `avg` divides the sum by
   * the present count, as a grouped average does.
   */
  private def attachedAggregate(
      frame: SqlConvert.Frame,
      inner: SqlConvert.Frame,
      outerKey: Int,
      innerKey: Int,
      local: Vector[Expression],
      call: AggregateCall,
  ): (SqlConvert.Frame, Int) =
    val filtered = local.foldLeft(inner)((current, part) => SqlPred.predicate(part, current))
    val (grouped, valueAt) = call match
      case AggregateCall.CountStar =>
        val rows = filtered.rows.groupColumns(Vector(innerKey), Vector.empty[Measure])
        (rows, named(rows, "count"))
      case AggregateCall.Single(measures, valueName) =>
        val rows = filtered.rows.groupColumns(Vector(innerKey), measures)
        (rows, named(rows, valueName))
      case AggregateCall.Average(column) =>
        val rows =
          filtered.rows.groupColumns(
            Vector(innerKey),
            Vector(Measure.Sum(column), Measure.Present(column)),
          )
        val widened =
          rows.compute(ColumnExpr.Cast(named(rows, "present"), ColumnKind.Float64), "denom")
        val averaged =
          widened.compute(ColumnExpr.Div(named(widened, "sum"), widthOf(widened) - 1), "avg")
        (averaged, widthOf(averaged) - 1)
    val countLike = call match
      case AggregateCall.CountStar => true
      case AggregateCall.Single(measures, _) => measures.exists(_.isInstanceOf[Measure.Present])
      case AggregateCall.Average(_) => false
    joinValue(frame, outerKey, grouped, valueAt, countLike = countLike)

  private enum AggregateCall:
    case CountStar
    case Single(measures: Vector[Measure], valueName: String)
    case Average(column: Int)

  private def aggregateOf(expr: Expression, inner: SqlConvert.Frame): Option[AggregateCall] =
    SqlConvert.unwrap(expr) match
      case function: Function if !function.isDistinct && !function.isUnique =>
        val name = function.getName
        if name == null then None
        else if name.equalsIgnoreCase("count") && SqlConvert.countStar(function) then
          Some(AggregateCall.CountStar)
        else
          SqlConvert.arguments(function) match
            case List(arg) =>
              SqlConvert.unwrap(arg) match
                case column: Column =>
                  SqlFrom.owned(inner, column).flatMap { at =>
                    name.toLowerCase(java.util.Locale.ENGLISH) match
                      case "count" =>
                        Some(AggregateCall.Single(Vector(Measure.Present(at)), "present"))
                      case "sum" => Some(AggregateCall.Single(Vector(Measure.Sum(at)), "sum"))
                      case "min" => Some(AggregateCall.Single(Vector(Measure.Min(at)), "min"))
                      case "max" => Some(AggregateCall.Single(Vector(Measure.Max(at)), "max"))
                      case "avg" => Some(AggregateCall.Average(at))
                      case _ => None
                  }
                case _ => None
            case _ => None
      case _ => None

  /**
   * Left-join the per-key `grouped` values onto the outer rows, keeping the outer shape and a null
   * value for outer rows whose correlation key is null or joins no inner row.
   */
  private def joinValue(
      frame: SqlConvert.Frame,
      outerKey: Int,
      grouped: Dataset[Row],
      valueAt: Int,
      countLike: Boolean = false,
  ): (SqlConvert.Frame, Int) =
    val valueKind =
      SqlConvert.fieldsOf(grouped).lift(valueAt).map(_.kind).getOrElse {
        throw ScarletFailure.user("a group did not emit the correlated value")
      }
    val spec = SqlConvert.outerSpec(frame)
    val width = spec.size
    val flagged = frame.rows.compute(ColumnExpr.IsNull(outerKey), "corrNull")
    val flag = widthOf(flagged) - 1
    val present = flagged
      .filterColumn(flag, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(false)))
      .projectColumns(spec)
    val missing = flagged
      .filterColumn(flag, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
      .projectColumns(spec)
    val joined = SqlRel.leftJoin(present, grouped, Vector(outerKey), Vector(0))
    val valueOrdinal = width + keptBefore(valueAt)
    val withValue = joined.projectColumns(spec :+ ((valueOrdinal, "corr")))
    val combined = withValue.union(nullValue(missing, spec, valueKind))
    if !countLike then (frame.copy(rows = combined), width)
    else
      // A count of no rows is zero, not null: a left-join miss and a null correlation key
      // both leave the value null, and both count as an empty set.
      val flagAt = widthOf(combined)
      val flagged = combined.compute(ColumnExpr.IsNull(widthOf(combined) - 1), "corrIsNull")
      val withZero = flagged.compute(ColumnExpr.Lit(ColumnLiteral.Int64(0L)), "corrZero")
      val filled =
        withZero.compute(
          ColumnExpr.Case(flagAt, Some(widthOf(withZero) - 1), Some(widthOf(combined) - 1)),
          "corrFilled",
        )
      (frame.copy(rows = filled.projectColumns(spec :+ ((widthOf(filled) - 1, "corr")))), width)

  private def references(
      plain: PlainSelect,
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): Boolean =
    val selected = SqlConvert.itemsOf(plain).map(SqlConvert.expressionOf)
    val where = Option(plain.getWhere).toList
    (selected ++ where).exists(expr => SqlFrom.mentionsOuter(expr, outer, inner))

  private def single(plain: PlainSelect): Expression =
    SqlConvert.itemsOf(plain) match
      case List(item) => SqlConvert.expressionOf(item)
      case _ => throw ScarletFailure.user("a scalar subquery must be one column")

  /**
   * A list group emits `count` before the min. Two inner rows for one outer key fail the query.
   */
  private def refuseMany(
      frame: SqlConvert.Frame,
      grouped: Dataset[Row],
      outerKey: Int,
  ): Unit =
    val many =
      grouped.filterColumn(
        named(grouped, "count"),
        ColumnCompare(CompareOp.Gt, ColumnLiteral.Int64(1L)),
      )
    if SqlRel.join(frame.rows, many, outerKey, 0).count() > 0 then
      throw ScarletFailure.user("a correlated scalar returned more than one row")

  /** Columns of `grouped` that a join on column 0 still appends before `ordinal`. */
  private def keptBefore(ordinal: Int): Int =
    (0 until ordinal).count(index => index != 0)

  private def nullValue(
      rows: Dataset[Row],
      spec: Vector[(Int, String)],
      kind: ColumnKind,
  ): Dataset[Row] =
    val withFalse = rows.compute(ColumnExpr.Lit(ColumnLiteral.Bool(false)), "corrNo")
    val no = widthOf(withFalse) - 1
    val withSample = withFalse.compute(ColumnExpr.Lit(correlateSample(kind)), "corrSample")
    val sample = widthOf(withSample) - 1
    val cased = withSample.compute(ColumnExpr.Case(no, Some(sample), None), "corrValue")
    cased.projectColumns(spec :+ ((widthOf(cased) - 1, "corr")))

  /**
   * A present sample of `kind` for the null arm. A searched case cannot build a date, a timestamp,
   * or a time, so those kinds fail here instead of as a raw argument error.
   */
  private def correlateSample(kind: ColumnKind): ColumnLiteral = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
        ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Binary |
        ColumnKind.Uuid =>
      SqlParams.sampleLiteral(kind)
    case other =>
      throw ScarletFailure.unsupported(s"correlation of $other is not supported")

  private[sql] def sameKind(left: ColumnKind, right: ColumnKind): Boolean = (left, right) match
    case (ColumnKind.Int32, ColumnKind.Int32) => true
    case (ColumnKind.Int64, ColumnKind.Int64) => true
    case (ColumnKind.Utf8, ColumnKind.Utf8) => true
    case (
          ColumnKind.Decimal(leftPrecision, leftScale),
          ColumnKind.Decimal(rightPrecision, rightScale),
        ) =>
      leftPrecision == rightPrecision && leftScale == rightScale
    case _ => false

  private def named(rows: Dataset[Row], name: String): Int =
    val found = SqlConvert.fieldsOf(rows).indexWhere(field => field.name == name)
    if found < 0 then throw ScarletFailure.user(s"a group did not emit $name")
    else found

  private def widthOf(rows: Dataset[Row]): Int = SqlConvert.fieldsOf(rows).size

  private def mismatch(): Nothing =
    throw ScarletFailure.user("correlation needs the same int, long, decimal, or text")

  private[sql] def refuse(): Nothing =
    throw ScarletFailure.unsupported(SqlFrom.correlationRefused)
