package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.Expression
import net.sf.jsqlparser.schema.Table
import net.sf.jsqlparser.statement.select.{ParenthesedSelect, PlainSelect}

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * Equality correlation for one outer column.
 *
 * The inner rows are grouped by that key and joined back. A scalar with no inner row is null. Two
 * or more inner rows for an outer key fail the query. `IN` joins on the correlation and keeps the
 * row when the selected key matches. Keys are an int, a long, or a decimal of the same precision
 * and scale.
 */
private[sql] object SqlCorrelate:

  private val refused: String = "a correlated subquery is not supported"

  /** A correlated scalar column, or [[None]] when the subquery does not see the outer row. */
  def place(
      select: ParenthesedSelect,
      frame: SqlConvert.Frame,
  ): Option[(SqlConvert.Frame, Int)] =
    val plain = select.getPlainSelect
    if plain == null || plain.getFromItem == null || joined(plain) then None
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
    val joined = frame.rows.joinColumns(pairs, outerKey, 0)
    val width = SqlConvert.schema(frame).size
    val compared =
      joined.compute(ColumnExpr.Compare(CompareOp.Eq, outerColumn, width), "inEq")
    val hits = compared
      .filterColumn(width + 1, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
      .projectColumns(outerSpec(frame))
    if isNot then
      val open = frame.rows
        .projectColumns(outerSpec(frame))
        .except(hits, all = true)
        .except(nullKeys(frame, filtered.rows, outerKey, innerKey, selected), all = true)
      val unknown =
        nullCompared(frame, filtered.rows, outerColumn, outerKey, innerKey)
      frame.copy(rows = open.except(unknown, all = true))
    else frame.copy(rows = hits)

  /** Distinct `(correlation, selected)` pairs. One column is grouped once and projected twice. */
  private def pairRows(
      rows: DistCollection[WideRow],
      innerKey: Int,
      selected: Int,
  ): DistCollection[WideRow] =
    val grouped =
      if innerKey == selected then
        rows.groupColumns(Vector(innerKey), Vector(Measure.Min(selected)))
      else rows.groupColumns(Vector(innerKey, selected), Vector(Measure.Min(selected)))
    val valueAt = if innerKey == selected then named(grouped, "min") else 1
    grouped.projectColumns(Vector((0, "k"), (valueAt, "n")))

  /** Outer rows whose correlation key joins a null selected value. */
  private def nullKeys(
      frame: SqlConvert.Frame,
      rows: DistCollection[WideRow],
      outerKey: Int,
      innerKey: Int,
      selected: Int,
  ): DistCollection[WideRow] =
    val flagged = rows.compute(ColumnExpr.IsNull(selected), "inNull")
    val nulls = flagged.filterColumn(
      widthOf(flagged) - 1,
      ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)),
    )
    val keys = nulls.groupColumns(innerKey, innerKey).projectColumns(Vector((0, "poison")))
    frame.rows.joinColumns(keys, outerKey, 0).projectColumns(outerSpec(frame))

  /**
   * A null outer value compared with a non-empty inner list is unknown. An empty list, including a
   * null correlation key, keeps the outer row.
   */
  private def nullCompared(
      frame: SqlConvert.Frame,
      rows: DistCollection[WideRow],
      outerColumn: Int,
      outerKey: Int,
      innerKey: Int,
  ): DistCollection[WideRow] =
    val flagged = frame.rows.compute(ColumnExpr.IsNull(outerColumn), "inNull")
    val nulls = flagged.filterColumn(
      widthOf(flagged) - 1,
      ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)),
    )
    val keys = rows.groupColumns(innerKey, innerKey).projectColumns(Vector((0, "k")))
    nulls.joinColumns(keys, outerKey, 0).projectColumns(outerSpec(frame))

  private def attached(
      plain: PlainSelect,
      frame: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val (outerKey, innerKey, local) = oneLink(plain.getWhere, frame, inner)
    if !sameKind(SqlConvert.kindAt(frame, outerKey), SqlConvert.kindAt(inner, innerKey)) then
      mismatch()
    val expr = single(plain)
    if SqlFrom.mentionsOuter(expr, frame, inner) then refuse()
    val (valued, valueAt) = SqlExpr.side(expr, inner)
    val filtered = local.foldLeft(valued)((current, part) => SqlPred.predicate(part, current))
    val grouped =
      filtered.rows.groupColumns(Vector(innerKey), Vector(Measure.Min(valueAt)))
    refuseMany(frame, grouped, outerKey)
    val minAt = named(grouped, "min")
    val valueKind = schemaOf(grouped)(minAt).kind
    val spec = outerSpec(frame)
    val width = spec.size
    val flagged = frame.rows.compute(ColumnExpr.IsNull(outerKey), "corrNull")
    val flag = widthOf(flagged) - 1
    val present = flagged
      .filterColumn(flag, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(false)))
      .projectColumns(spec)
    val missing = flagged
      .filterColumn(flag, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
      .projectColumns(spec)
    val joined = present.leftJoinColumns(grouped, outerKey, 0)
    val valueOrdinal = width + keptBefore(minAt)
    val withValue = joined.projectColumns(spec :+ ((valueOrdinal, "corr")))
    val combined = withValue.union(nullValue(missing, spec, valueKind))
    (frame.copy(rows = combined), width)

  private def oneLink(
      where: Expression,
      outer: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): (Int, Int, Vector[Expression]) =
    val parts = if where == null then Nil else SqlFrom.conjuncts(where)
    val (link, local) =
      parts.foldLeft((Option.empty[(Int, Int)], Vector.empty[Expression])) {
        case ((found, rest), part) =>
          SqlFrom.equiLink(part, outer, inner) match
            case Some(pair) =>
              if found.isDefined then refuse()
              (Some(pair), rest)
            case None if SqlFrom.mentionsOuter(part, outer, inner) =>
              refuse()
            case None =>
              (found, rest :+ part)
      }
    link match
      case Some((outerKey, innerKey)) => (outerKey, innerKey, local)
      case None => refuse()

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
      case _ => throw new IllegalArgumentException("a scalar subquery must be one column")

  /**
   * A list group emits `count` before the min. Two inner rows for one outer key fail the query.
   */
  private def refuseMany(
      frame: SqlConvert.Frame,
      grouped: DistCollection[WideRow],
      outerKey: Int,
  ): Unit =
    val many =
      grouped.filterColumn(
        named(grouped, "count"),
        ColumnCompare(CompareOp.Gt, ColumnLiteral.Int64(1L)),
      )
    if frame.rows.joinColumns(many, outerKey, 0).count() > 0 then
      throw new IllegalArgumentException("a correlated scalar returned more than one row")

  /** Columns of `grouped` that a join on column 0 still appends before `ordinal`. */
  private def keptBefore(ordinal: Int): Int =
    (0 until ordinal).count(index => index != 0)

  private def nullValue(
      rows: DistCollection[WideRow],
      spec: Vector[(Int, String)],
      kind: ColumnKind,
  ): DistCollection[WideRow] =
    val withFalse = rows.compute(ColumnExpr.Lit(ColumnLiteral.Bool(false)), "corrNo")
    val no = widthOf(withFalse) - 1
    val withSample = withFalse.compute(ColumnExpr.Lit(sampleOf(kind)), "corrSample")
    val sample = widthOf(withSample) - 1
    val cased = withSample.compute(ColumnExpr.Case(no, Some(sample), None), "corr")
    cased.projectColumns(spec :+ ((widthOf(cased) - 1, "corr")))

  private def sampleOf(kind: ColumnKind): ColumnLiteral = kind match
    case ColumnKind.Int32 => ColumnLiteral.Int32(0)
    case ColumnKind.Int64 => ColumnLiteral.Int64(0L)
    case ColumnKind.Decimal(precision, scale) =>
      ColumnLiteral.Decimal(precision, scale, 0L)
    case other => throw new IllegalArgumentException(s"correlation of $other is not supported")

  private[sql] def sameKind(left: ColumnKind, right: ColumnKind): Boolean = (left, right) match
    case (ColumnKind.Int32, ColumnKind.Int32) => true
    case (ColumnKind.Int64, ColumnKind.Int64) => true
    case (
          ColumnKind.Decimal(leftPrecision, leftScale),
          ColumnKind.Decimal(rightPrecision, rightScale),
        ) =>
      leftPrecision == rightPrecision && leftScale == rightScale
    case _ => false

  private def joined(plain: PlainSelect): Boolean =
    val joins = plain.getJoins
    joins != null && !joins.isEmpty

  private def outerSpec(frame: SqlConvert.Frame): Vector[(Int, String)] =
    SqlConvert.schema(frame).zipWithIndex.map { (field, ordinal) =>
      (ordinal, field.name)
    }

  private def named(rows: DistCollection[WideRow], name: String): Int =
    val found = schemaOf(rows).indexWhere(field => field.name == name)
    if found < 0 then throw new IllegalArgumentException(s"a group did not emit $name")
    else found

  private def widthOf(rows: DistCollection[WideRow]): Int = schemaOf(rows).size

  private def schemaOf(rows: DistCollection[WideRow]): Vector[ColumnField] =
    WideFields
      .known(rows.plan)
      .getOrElse(throw new IllegalArgumentException("the table has no wide schema"))

  private def mismatch(): Nothing =
    throw new IllegalArgumentException("correlation needs the same int, long, or decimal")

  private def refuse(): Nothing =
    throw new IllegalArgumentException(refused)
