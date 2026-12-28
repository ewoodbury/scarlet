package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import net.sf.jsqlparser.expression.operators.arithmetic.Multiplication
import net.sf.jsqlparser.expression.{
  DoubleValue,
  Expression,
  Function,
  LongValue,
  SignedExpression,
}
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.{ParenthesedSelect, PlainSelect}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * A correlated sum, min, max, or average joined back and compared.
 *
 * The inner rows share one or two outer keys. The inner from may join, and a qualifier that names
 * one of those tables stays inner. A comma join keeps every where conjunct that is not its
 * equality. Local filters run first. Average divides the grouped sum by the non-null count. A
 * decimal sum uses that scale, and a coefficient widens it to float. A null sum does not match. A
 * coefficient is a numeric literal multiplied by that aggregate. Any other correlated shape stays
 * out.
 */
private[sql] object MinMatch:

  def apply(
      expr: Expression,
      frame: SqlConvert.Frame,
      outerValue: Int,
      op: CompareOp,
  ): Option[SqlConvert.Frame] =
    select(expr).flatMap { plain =>
      argument(plain).flatMap { (function, coefficient) =>
        aggregateName(function).flatMap { name =>
          measureOf(function).flatMap { measure =>
            opened(plain, frame).flatMap { read =>
              val inner = read.frame
              read.where.flatMap(linked(_, frame, inner)).flatMap { (pairs, local) =>
                ordinal(measure, inner).flatMap { measureOrdinal =>
                  if ready(frame, inner, pairs, outerValue, measureOrdinal, name, coefficient)
                  then
                    Some(
                      joined(
                        frame,
                        inner,
                        pairs,
                        outerValue,
                        measureOrdinal,
                        local,
                        name,
                        coefficient,
                        op,
                      ),
                    )
                  else None
                }
              }
            }
          }
        }
      }
    }

  private def select(expr: Expression): Option[PlainSelect] = SqlConvert.unwrap(expr) match
    case body: ParenthesedSelect =>
      val plain = body.getPlainSelect
      if plain == null || blocked(plain) then None else Some(plain)
    case _ => None

  private def blocked(plain: PlainSelect): Boolean =
    val ordering = plain.getOrderByElements
    plain.getDistinct != null || plain.getGroupBy != null || plain.getHaving != null ||
    plain.getLimit != null || (ordering != null && !ordering.isEmpty)

  private def argument(plain: PlainSelect): Option[(Function, Option[Double])] =
    SqlConvert.itemsOf(plain) match
      case List(item) => piece(SqlConvert.unwrap(SqlConvert.expressionOf(item)))
      case _ => None

  private def piece(expr: Expression): Option[(Function, Option[Double])] = expr match
    case function: Function => Some((function, None))
    case mul: Multiplication =>
      product(mul.getLeftExpression, mul.getRightExpression).orElse(
        product(mul.getRightExpression, mul.getLeftExpression),
      )
    case _ => None

  private def product(
      factor: Expression,
      aggregate: Expression,
  ): Option[(Function, Option[Double])] =
    coefficientOf(SqlConvert.unwrap(factor)).flatMap { value =>
      SqlConvert.unwrap(aggregate) match
        case function: Function => Some((function, Some(value)))
        case _ => None
    }

  private def coefficientOf(expr: Expression): Option[Double] = expr match
    case value: DoubleValue => Some(value.getValue)
    case value: LongValue => Some(value.getValue.toDouble)
    case signed: SignedExpression if signed.getSign == '-' =>
      signed.getExpression match
        case value: DoubleValue => Some(-value.getValue)
        case value: LongValue => Some(-value.getValue.toDouble)
        case _ => None
    case _ => None

  private def aggregateName(function: Function): Option[String] =
    val name = function.getName
    if name == null || function.isDistinct || function.isUnique then None
    else
      val lower = name.toLowerCase(Locale.ENGLISH)
      if lower == "min" || lower == "max" || lower == "sum" || lower == "avg" then Some(lower)
      else None

  private def measureOf(function: Function): Option[Expression] =
    SqlConvert.arguments(function) match
      case List(arg) => Some(arg)
      case _ => None

  private def opened(plain: PlainSelect, frame: SqlConvert.Frame): Option[SqlFrom.Read] =
    val from = plain.getFromItem
    if from == null then None
    else Some(SqlFrom.read(from, plain.getJoins, frame.tables, plain.getWhere))

  private def linked(
      where: Expression,
      frame: SqlConvert.Frame,
      inner: SqlConvert.Frame,
  ): Option[(Vector[(Int, Int)], Vector[Expression])] =
    if where == null then None
    else
      val (links, local) =
        SqlFrom
          .conjuncts(where)
          .foldLeft((Vector.empty[(Int, Int)], Vector.empty[Expression])) {
            case ((found, rest), part) =>
              if SqlSubquery.nested(part) then
                throw ScarletFailure.unsupported("a nested subquery is not supported")
              SqlFrom.equiLink(part, frame, inner) match
                case Some(pair) => (found :+ pair, rest)
                case None if SqlFrom.mentionsOuter(part, frame, inner) =>
                  (found :+ ((-1, -1)), rest)
                case None => (found, rest :+ part)
          }
      links match
        case Vector((outerKey, innerKey)) if outerKey >= 0 =>
          Some((Vector((outerKey, innerKey)), local))
        case Vector((firstOuter, firstInner), (secondOuter, secondInner))
            if firstOuter >= 0 && secondOuter >= 0 =>
          Some((Vector((firstOuter, firstInner), (secondOuter, secondInner)), local))
        case _ => None

  private def ordinal(measure: Expression, inner: SqlConvert.Frame): Option[Int] =
    SqlConvert.unwrap(measure) match
      case column: Column => SqlFrom.owned(inner, column)
      case _ => None

  private def ready(
      frame: SqlConvert.Frame,
      inner: SqlConvert.Frame,
      pairs: Vector[(Int, Int)],
      outerValue: Int,
      measureOrdinal: Int,
      aggregate: String,
      coefficient: Option[Double],
  ): Boolean =
    val produced =
      resultKind(SqlConvert.kindAt(inner, measureOrdinal), aggregate, coefficient.isDefined)
    val keys = pairs.forall { (outerKey, innerKey) =>
      SqlFrom.joinKey(SqlConvert.kindAt(frame, outerKey)) &&
      SqlFrom.joinKey(SqlConvert.kindAt(inner, innerKey))
    }
    keys && produced.exists(kind => comparable(SqlConvert.kindAt(frame, outerValue), kind))

  private def resultKind(
      measureKind: ColumnKind,
      aggregate: String,
      scaled: Boolean,
  ): Option[ColumnKind] =
    val base = aggregate match
      case "min" | "max" if extremum(measureKind) => Some(measureKind)
      case "sum" => summed(measureKind)
      case "avg" => summed(measureKind).map(_ => ColumnKind.Float64)
      case _ => None
    base
      .filter(kind => numeric(kind) || decimalKind(kind) || !scaled)
      .map(kind => if scaled then ColumnKind.Float64 else kind)

  private def joined(
      frame: SqlConvert.Frame,
      inner: SqlConvert.Frame,
      pairs: Vector[(Int, Int)],
      outerValue: Int,
      measureOrdinal: Int,
      local: Vector[Expression],
      aggregate: String,
      coefficient: Option[Double],
      op: CompareOp,
  ): SqlConvert.Frame =
    val filtered = local.foldLeft(inner)((current, part) => SqlPred.predicate(part, current))
    val outerKeys = pairs.map(_._1)
    val innerKeys = pairs.map(_._2)
    /* When the correlated aggregate can be computed from the outer frame `MinMatch` already holds,
     * the inner table is not scanned again. That needs a materialized outer frame, so both paths
     * share the same materialization gate. */
    val explaining = SqlConvert.explaining.value
    val outerMeasure =
      if explaining then None
      else outerMeasureOrdinal(frame, inner, pairs, measureOrdinal, aggregate, local)
    val base =
      if !explaining && (restrictible(frame, filtered, pairs) || outerMeasure.isDefined) then
        frame.copy(rows = SqlShared.materialize(frame.rows))
      else frame
    val mins = outerMeasure match
      case Some(outerOrdinal) =>
        projected(
          frame.copy(rows = base.rows),
          Vector(outerKeys.lift(0).getOrElse(refuse())),
          outerOrdinal,
          aggregate,
          coefficient,
        )
      case None =>
        projected(
          restricted(base, filtered, pairs),
          innerKeys,
          measureOrdinal,
          aggregate,
          coefficient,
        )
    val width = SqlConvert.schema(base).size
    val first = outerKeys.lift(0).getOrElse(refuse())
    val joinedRows = base.rows.joinColumns(mins, first, 0)
    val keyed = secondKey(base, joinedRows, outerKeys, width)
    val valueAt = width + outerKeys.size - 1
    val compared = keyed.compute(ColumnExpr.Compare(op, outerValue, valueAt), "m")
    val flag = WideFields
      .known(compared.plan)
      .map(_.size - 1)
      .getOrElse(refuse())
    frame.copy(
      rows = compared.filterColumn(flag, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true))),
    )

  /**
   * Restricts the inner scan to the distinct first outer key before grouping, when both keys are
   * int or long so `joinColumns` applies. The outer frame already carries every earlier conjunct,
   * so its keys are a superset of the keys any later conjunct keeps; aggregates for dropped keys
   * are simply unused. A null inner key never joins back, so dropping it here changes nothing.
   * Other key kinds keep the unrestricted aggregate.
   */
  /** The first pair restricts only when both keys are int or long, so `joinColumns` applies. */
  private def restrictible(
      frame: SqlConvert.Frame,
      filtered: SqlConvert.Frame,
      pairs: Vector[(Int, Int)],
  ): Boolean =
    pairs.lift(0).exists { case (outerKey, innerKey) =>
      intLong(SqlConvert.kindAt(frame, outerKey)) && intLong(SqlConvert.kindAt(filtered, innerKey))
    }

  private def restricted(
      frame: SqlConvert.Frame,
      filtered: SqlConvert.Frame,
      pairs: Vector[(Int, Int)],
  ): SqlConvert.Frame =
    pairs.lift(0) match
      case Some((outerKey, innerKey)) if restrictible(frame, filtered, pairs) =>
        val keyRows = frame.rows.projectColumns(Vector((outerKey, "k"))).distinct()
        filtered.copy(rows = filtered.rows.joinColumns(keyRows, innerKey, 0))
      case _ => filtered

  private def intLong(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 => true
    case _ => false

  /**
   * The measure ordinal in the outer frame when the correlated aggregate can be computed from the
   * outer frame `MinMatch` already holds, instead of scanning the inner table again.
   *
   * Correct only when the inner side has no predicate of its own beyond the correlation, the
   * aggregate is an average, minimum, or maximum (duplicating an outer row leaves those
   * unchanged), the measure names exactly one outer column of the same kind, every inner join that
   * built the outer frame joined on the correlation pair, and no outer filter touches an inner
   * column. A key present in the outer frame then carries every inner row with that key, and keys
   * absent from the outer frame are never compared.
   */
  private def outerMeasureOrdinal(
      frame: SqlConvert.Frame,
      inner: SqlConvert.Frame,
      pairs: Vector[(Int, Int)],
      measureOrdinal: Int,
      aggregate: String,
      local: Vector[Expression],
  ): Option[Int] =
    if local.nonEmpty || pairs.size != 1 || !outerAggregate(aggregate) then None
    else
      val (outerKey, innerKey) = pairs.lift(0).getOrElse(refuse())
      val innerFields = SqlConvert.schema(inner)
      val outerFields = SqlConvert.schema(frame)
      val innerKeyName = innerFields.lift(innerKey).map(_.name)
      val outerKeyName = outerFields.lift(outerKey).map(_.name)
      val measure = innerFields.lift(measureOrdinal)
      val candidates =
        outerFields.zipWithIndex.collect {
          case (field, ordinal)
              if measure.exists(m => sameName(field.name, m.name) && field.kind == m.kind) =>
            ordinal
        }
      candidates match
        case Vector(ordinal) =>
          val joinedOnKey =
            innerKeyName.exists { innerName =>
              frame.keptKeys.forall { case (_, dropped, leftKey) =>
                leftKey == outerKey &&
                (sameName(innerName, dropped) ||
                  outerKeyName.exists(outerName => sameName(innerName, outerName)))
              }
            }
          if joinedOnKey && heldPlanOk(frame, innerFields.map(_.name).toSet) then Some(ordinal)
          else None
        case _ => None

  private def outerAggregate(aggregate: String): Boolean =
    aggregate == "avg" || aggregate == "min" || aggregate == "max"

  private def sameName(left: String, right: String): Boolean =
    left.equalsIgnoreCase(right)

  /**
   * The outer frame is only scans, inner joins, filters, and binds, with no filter on an inner
   * column and no outer join. A filter on an inner column would drop inner rows the aggregate must
   * see, and an outer join may null-extend or drop the inner side.
   */
  private def heldPlanOk(frame: SqlConvert.Frame, innerNames: Set[String]): Boolean =
    DatasetPlans.plan(frame.rows) match
      case Plan.RelOp(rel, _) => heldNames(rel, innerNames).isDefined
      case _ => false

  private def heldNames(rel: Rel, innerNames: Set[String]): Option[Vector[String]] =
    rel match
      case Rel.Scan(schema, _) => Some(schema.fields.map(_.name))
      case Rel.Filter(input, column, _) =>
        heldNames(input, innerNames).flatMap { names =>
          if names.lift(column).exists(name => innerNames.contains(name)) then None
          else Some(names)
        }
      case Rel.Join(left, right, _, rightKey, _, outer, _, _) =>
        if outer then None
        else
          for
            leftNames <- heldNames(left, innerNames)
            rightNames <- heldNames(right, innerNames)
          yield leftNames ++ rightNames.patch(rightKey.ordinal, Nil, 1)
      case Rel.Project(input, spec, _) =>
        // Look through a projection to the filters under it. Keep each source column's own
        // name, so a renamed inner column is still recognized. A computed column is not a
        // plain source column, so the frame falls back to the inner scan.
        heldNames(input, innerNames).flatMap { names =>
          spec.foldLeft(Option(Vector.empty[String])) { (acc, item) =>
            item._1 match
              case Expr.Col(source) =>
                acc.flatMap(found => names.lift(source).map(name => found :+ name))
              case _ => None
          }
        }
      case _ => None

  /** The join drops the first key. A second key is the first column that remains. */
  private def secondKey(
      frame: SqlConvert.Frame,
      rows: Dataset[Row],
      outerKeys: Vector[Int],
      width: Int,
  ): Dataset[Row] =
    outerKeys.lift(1) match
      case None => rows
      case Some(outerKey) =>
        val base = frame.copy(rows = rows)
        val (marked, flag) = base.bind(ColumnExpr.Compare(CompareOp.Eq, outerKey, width))
        marked.filter(flag, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true))).rows

  private def refuse(): Nothing =
    throw ScarletFailure.unsupported("a correlated subquery is not supported")

  private def projected(
      filtered: SqlConvert.Frame,
      keys: Vector[Int],
      measureOrdinal: Int,
      aggregate: String,
      coefficient: Option[Double],
  ): Dataset[Row] =
    val grouped = groupedRows(filtered, keys, measureOrdinal, aggregate)
    val (computed, ordinal) =
      if aggregate == "avg" then averaged(grouped)
      else (grouped, ordinalNamed(grouped, aggregate))
    val (scaledRows, valueAt) = coefficient match
      case None => (computed, ordinal)
      case Some(factor) => multiply(computed, ordinal, factor)
    val spec =
      if keys.size == 1 then Vector((0, "k"), (valueAt, "least"))
      else Vector((0, "k"), (1, "k2"), (valueAt, "least"))
    scaledRows.projectColumns(spec)

  /**
   * A decimal or temporal min or max, and every average, use the measure list. One int key keeps
   * the classic group.
   */
  private def groupedRows(
      filtered: SqlConvert.Frame,
      keys: Vector[Int],
      measureOrdinal: Int,
      aggregate: String,
  ): Dataset[Row] =
    val kind = SqlConvert.kindAt(filtered, measureOrdinal)
    if aggregate == "avg" || decimalKind(kind) || temporalKind(kind) then
      val measures = aggregate match
        case "avg" => Vector(Measure.Sum(measureOrdinal), Measure.Present(measureOrdinal))
        case "min" => Vector(Measure.Min(measureOrdinal))
        case "max" => Vector(Measure.Max(measureOrdinal))
        case "sum" => Vector(Measure.Sum(measureOrdinal))
        case _ => refuse()
      filtered.rows.groupColumns(keys, measures)
    else
      keys match
        case Vector(key) => filtered.rows.groupColumns(key, measureOrdinal)
        case Vector(key, second) => filtered.rows.groupColumns(key, second, measureOrdinal)
        case _ => refuse()

  private def averaged(grouped: Dataset[Row]): (Dataset[Row], Int) =
    val sumAt = ordinalNamed(grouped, "sum")
    val presentAt = ordinalNamed(grouped, "present")
    val sumKind = SqlConvert.fieldsOf(grouped).lift(sumAt).map(_.kind)
    sumKind match
      case Some(ColumnKind.Decimal(_, _)) =>
        val divided = grouped.compute(ColumnExpr.Div(sumAt, presentAt), "quot")
        (divided, widthOf(divided) - 1)
      case _ =>
        val castSum = grouped.compute(ColumnExpr.Cast(sumAt, ColumnKind.Float64), "castSum")
        val sumOrdinal = widthOf(castSum) - 1
        val castPresent =
          castSum.compute(ColumnExpr.Cast(presentAt, ColumnKind.Float64), "castPresent")
        val presentOrdinal = widthOf(castPresent) - 1
        val divided = castPresent.compute(ColumnExpr.Div(sumOrdinal, presentOrdinal), "quot")
        (divided, widthOf(divided) - 1)

  private def multiply(
      rows: Dataset[Row],
      ordinal: Int,
      factor: Double,
  ): (Dataset[Row], Int) =
    val withFactor = rows.compute(ColumnExpr.Lit(ColumnLiteral.Float64(factor)), "factor")
    val factorAt = widthOf(withFactor) - 1
    val scaled = withFactor.compute(ColumnExpr.Mul(ordinal, factorAt), "scaled")
    (scaled, widthOf(scaled) - 1)

  private def ordinalNamed(rows: Dataset[Row], name: String): Int =
    val found = SqlConvert.fieldsOf(rows).indexWhere(field => field.name == name)
    if found < 0 then throw ScarletFailure.user(s"a group did not emit $name")
    else found

  private def widthOf(rows: Dataset[Row]): Int = SqlConvert.fieldsOf(rows).size

  private def summed(kind: ColumnKind): Option[ColumnKind] = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 => Some(ColumnKind.Int64)
    case ColumnKind.Float32 | ColumnKind.Float64 => Some(ColumnKind.Float64)
    case ColumnKind.Decimal(_, scale) =>
      Some(ColumnKind.Decimal(DecimalRules.MaxPrecision, scale))
    case ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
      None

  private def extremum(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
        ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time =>
      true
    case ColumnKind.Bool | ColumnKind.Binary | ColumnKind.Uuid => false

  private def numeric(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 => true
    case ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date |
        ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
      false

  private def decimalKind(kind: ColumnKind): Boolean = SqlConvert.decimalKind(kind)

  private def temporalKind(kind: ColumnKind): Boolean = SqlConvert.temporalKind(kind)

  private def floatKind(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Float32 | ColumnKind.Float64 => true
    case _ => false

  private def comparable(left: ColumnKind, right: ColumnKind): Boolean =
    left == right || (numeric(left) && numeric(right)) ||
      (decimalKind(left) && floatKind(right)) || (decimalKind(right) && floatKind(left))
