package com.ewoodbury.scarlet.sql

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

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * A correlated sum, min, max, or average joined back and compared.
 *
 * The inner rows share one outer key. The inner from may join, and a qualifier that names one of
 * those tables stays inner. A comma join keeps every where conjunct that is not its equality.
 * Local filters run first. Average divides the grouped sum by the non-null count. A null sum does
 * not match. A coefficient is a numeric literal multiplied by that aggregate. Any other correlated
 * shape stays out.
 */
private object MinMatch:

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
              linked(read.where, frame, inner).flatMap { (outerKey, innerKey, local) =>
                ordinal(measure, inner).flatMap { measureOrdinal =>
                  if ready(
                      frame,
                      inner,
                      outerKey,
                      innerKey,
                      outerValue,
                      measureOrdinal,
                      name,
                      coefficient,
                    )
                  then
                    Some(
                      joined(
                        frame,
                        inner,
                        outerKey,
                        innerKey,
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
  ): Option[(Int, Int, Vector[Expression])] =
    if where == null then None
    else
      val (links, local) =
        SqlFrom
          .conjuncts(where)
          .foldLeft((Vector.empty[(Int, Int)], Vector.empty[Expression])) {
            case ((found, rest), part) =>
              if SqlSubquery.nested(part) then
                throw new IllegalArgumentException("a nested subquery is not supported")
              SqlFrom.equiLink(part, frame, inner) match
                case Some(pair) => (found :+ pair, rest)
                case None if SqlFrom.mentionsOuter(part, frame, inner) =>
                  (found :+ ((-1, -1)), rest)
                case None => (found, rest :+ part)
          }
      links match
        case Vector((outerKey, innerKey)) if outerKey >= 0 => Some((outerKey, innerKey, local))
        case _ => None

  private def ordinal(measure: Expression, inner: SqlConvert.Frame): Option[Int] =
    SqlConvert.unwrap(measure) match
      case column: Column => SqlFrom.owned(inner, column)
      case _ => None

  private def ready(
      frame: SqlConvert.Frame,
      inner: SqlConvert.Frame,
      outerKey: Int,
      innerKey: Int,
      outerValue: Int,
      measureOrdinal: Int,
      aggregate: String,
      coefficient: Option[Double],
  ): Boolean =
    val produced =
      resultKind(SqlConvert.kindAt(inner, measureOrdinal), aggregate, coefficient.isDefined)
    SqlFrom.joinKey(SqlConvert.kindAt(frame, outerKey)) &&
    SqlFrom.joinKey(SqlConvert.kindAt(inner, innerKey)) &&
    produced.exists(kind => comparable(SqlConvert.kindAt(frame, outerValue), kind))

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
      .filter(kind => numeric(kind) || !scaled)
      .map(kind => if scaled then ColumnKind.Float64 else kind)

  private def joined(
      frame: SqlConvert.Frame,
      inner: SqlConvert.Frame,
      outerKey: Int,
      innerKey: Int,
      outerValue: Int,
      measureOrdinal: Int,
      local: Vector[Expression],
      aggregate: String,
      coefficient: Option[Double],
      op: CompareOp,
  ): SqlConvert.Frame =
    val filtered = local.foldLeft(inner)((current, part) => SqlPred.predicate(part, current))
    val mins = projected(filtered, innerKey, measureOrdinal, aggregate, coefficient)
    val width = SqlConvert.schema(frame).size
    val compared = frame.rows
      .joinColumns(mins, outerKey, 0)
      .compute(ColumnExpr.Compare(op, outerValue, width), "m")
    frame.copy(
      rows = compared.filterColumn(
        width + 1,
        ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)),
      ),
    )

  private def projected(
      filtered: SqlConvert.Frame,
      innerKey: Int,
      measureOrdinal: Int,
      aggregate: String,
      coefficient: Option[Double],
  ): DistCollection[WideRow] =
    val grouped =
      if aggregate == "avg" then averageGroup(filtered, innerKey, measureOrdinal)
      else filtered.rows.groupColumns(innerKey, measureOrdinal)
    val (computed, ordinal) =
      if aggregate == "avg" then averaged(grouped)
      else (grouped, ordinalNamed(grouped, aggregate))
    val (scaledRows, valueAt) = coefficient match
      case None => (computed, ordinal)
      case Some(factor) => multiply(computed, ordinal, factor)
    scaledRows.projectColumns(Vector((0, "k"), (valueAt, "least")))

  private def averageGroup(
      filtered: SqlConvert.Frame,
      innerKey: Int,
      measureOrdinal: Int,
  ): DistCollection[WideRow] =
    filtered.rows.groupColumns(
      Vector(innerKey),
      Vector(Measure.Sum(measureOrdinal), Measure.Present(measureOrdinal)),
    )

  private def averaged(grouped: DistCollection[WideRow]): (DistCollection[WideRow], Int) =
    val sumAt = ordinalNamed(grouped, "sum")
    val presentAt = ordinalNamed(grouped, "present")
    val castSum = grouped.compute(ColumnExpr.Cast(sumAt, ColumnKind.Float64), "castSum")
    val sumOrdinal = widthOf(castSum) - 1
    val castPresent =
      castSum.compute(ColumnExpr.Cast(presentAt, ColumnKind.Float64), "castPresent")
    val presentOrdinal = widthOf(castPresent) - 1
    val divided = castPresent.compute(ColumnExpr.Div(sumOrdinal, presentOrdinal), "quot")
    (divided, widthOf(divided) - 1)

  private def multiply(
      rows: DistCollection[WideRow],
      ordinal: Int,
      factor: Double,
  ): (DistCollection[WideRow], Int) =
    val withFactor = rows.compute(ColumnExpr.Lit(ColumnLiteral.Float64(factor)), "factor")
    val factorAt = widthOf(withFactor) - 1
    val scaled = withFactor.compute(ColumnExpr.Mul(ordinal, factorAt), "scaled")
    (scaled, widthOf(scaled) - 1)

  private def ordinalNamed(rows: DistCollection[WideRow], name: String): Int =
    val found = schemaOf(rows).indexWhere(field => field.name == name)
    if found < 0 then throw new IllegalArgumentException(s"a group did not emit $name")
    else found

  private def widthOf(rows: DistCollection[WideRow]): Int = schemaOf(rows).size

  private def schemaOf(rows: DistCollection[WideRow]): Vector[ColumnField] =
    WideFields
      .known(rows.plan)
      .getOrElse(
        throw new IllegalArgumentException("the table has no wide schema"),
      )

  private def summed(kind: ColumnKind): Option[ColumnKind] = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 => Some(ColumnKind.Int64)
    case ColumnKind.Float32 | ColumnKind.Float64 => Some(ColumnKind.Float64)
    case ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) => None

  private def extremum(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
        ColumnKind.Utf8 =>
      true
    case ColumnKind.Bool | ColumnKind.Decimal(_, _) => false

  private def numeric(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 => true
    case ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) => false

  private def comparable(left: ColumnKind, right: ColumnKind): Boolean =
    left == right || (numeric(left) && numeric(right))
