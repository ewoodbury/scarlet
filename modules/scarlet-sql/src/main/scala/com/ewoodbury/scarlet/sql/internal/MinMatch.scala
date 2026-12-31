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
    plain.getLimit != null || plain.getOffset != null || plain.getFetch != null ||
    plain.getQualify != null || plain.getWithItemsList != null ||
    (ordering != null && !ordering.isEmpty)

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
      if isAggregateName(lower) then Some(lower)
      else None

  private def measureOf(function: Function): Option[Expression] =
    SqlConvert.arguments(function) match
      case List(arg) => Some(arg)
      case _ => None

  private def opened(plain: PlainSelect, frame: SqlConvert.Frame): Option[SqlFrom.Read] =
    val from = plain.getFromItem
    if from == null then None
    else Some(SqlFrom.read(from, plain.getJoins, frame.tables, plain.getWhere, SqlReads.of(plain)))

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
    /* Group the outer frame when it already holds the inner population. Otherwise restrict the
     * inner scan to the outer keys. Copy the outer frame when that copy is shared with an inner
     * table, so the join back does not scan it again. Query 20's part side is not in the lineitem
     * aggregate, and copying every part column was slower than reading the filtered side twice. */
    val covered = coveredOrdinal(frame, inner, pairs, measureOrdinal, aggregate, local)
    val share =
      !SqlConvert.explaining.value && (covered.isDefined ||
        (restrictible(frame, filtered, pairs) && holdsInner(frame, inner)))
    val held =
      if share then frame.copy(rows = SqlShared.materialize(frame.rows)) else frame
    val mins = covered match
      case Some(outerOrdinal) =>
        projected(frame.copy(rows = held.rows), outerKeys, outerOrdinal, aggregate, coefficient)
      case None =>
        projected(
          restricted(held, filtered, pairs),
          innerKeys,
          measureOrdinal,
          aggregate,
          coefficient,
        )
    val width = SqlConvert.schema(held).size
    val first = outerKeys.lift(0).getOrElse(refuse())
    val joinedRows = SqlRel.join(held.rows, mins, first, 0)
    val keyed = secondKey(held, joinedRows, outerKeys, width)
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
        filtered.copy(rows = SqlRel.join(filtered.rows, keyRows, innerKey, 0))
      case _ => filtered

  private def intLong(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 => true
    case _ => false

  /**
   * The measure ordinal in the outer frame when grouping that frame by the correlation keys
   * produces the correlated aggregate, so the inner tables are not scanned again.
   *
   * The inner query must not add a predicate the outer frame lacks. Sum is kept only when the two
   * plans scan and join the same tables: an extra join duplicates rows and would change it.
   * Minimum, maximum, and average survive an extra join that attaches a table on a correlation
   * key, because every row of one key is duplicated by the same factor or the key disappears. An
   * extra filter on an inner column, an outer join, or a renamed column keeps the inner scan.
   */
  private def coveredOrdinal(
      frame: SqlConvert.Frame,
      inner: SqlConvert.Frame,
      pairs: Vector[(Int, Int)],
      measureOrdinal: Int,
      aggregate: String,
      local: Vector[Expression],
  ): Option[Int] =
    if local.nonEmpty || !heldAggregate(aggregate) then None
    else
      val innerFields = SqlConvert.schema(inner)
      val outerFields = SqlConvert.schema(frame)
      val measure = innerFields.lift(measureOrdinal)
      val candidates =
        outerFields.zipWithIndex.collect {
          case (field, ordinal)
              if measure.exists(m => sameName(field.name, m.name) && field.kind == m.kind) =>
            ordinal
        }
      val keyNames = pairs.flatMap { (outerKey, innerKey) =>
        for
          outerName <- outerFields.lift(outerKey).map(field => lower(field.name))
          innerName <- innerFields.lift(innerKey).map(field => lower(field.name))
        yield (outerName, innerName)
      }
      candidates match
        case Vector(ordinal)
            if keyNames.size == pairs.size && covers(frame, inner, keyNames, aggregate) =>
          Some(ordinal)
        case _ => None

  private def heldAggregate(aggregate: String): Boolean = isAggregateName(lower(aggregate))

  private def isAggregateName(lower: String): Boolean =
    lower == "min" || lower == "max" || lower == "sum" || lower == "avg"

  private def sameName(left: String, right: String): Boolean =
    left.equalsIgnoreCase(right)

  private def lower(name: String): String = name.toLowerCase(Locale.ENGLISH)

  /** One table. Two tables may have the same column names, so the source tells them apart. */
  private final class Table(val source: AnyRef, val names: Vector[String]):
    override def equals(other: Any): Boolean = other match
      case table: Table => table.source eq source
      case _ => false
    override def hashCode: Int = System.identityHashCode(source)

  /** Scans, filters, and inner-join key names of a scan/filter/join/project tree. */
  private final case class Pop(
      scans: Vector[Table],
      filters: Vector[(String, ColumnCompare)],
      joins: Vector[(String, String)],
  )

  /**
   * The outer plan reads a table the inner aggregate also reads, so one copy serves both. A single
   * table stays a table scan, and a semi-join may hide its scan under an aggregate.
   */
  private def holdsInner(frame: SqlConvert.Frame, inner: SqlConvert.Frame): Boolean =
    (tableScans(frame.rows), tableScans(inner.rows)) match
      case (Some(outerScans), Some(innerScans)) => contained(innerScans, outerScans)
      case _ => true

  /** Two scans of one table source are the same table. */
  private def identity(plan: Plan[?]): AnyRef = plan match
    case Plan.TableScan(source) => source
    case other => other

  private def tableScans(rows: Dataset[Row]): Option[Vector[Table]] =
    DatasetPlans.plan(rows) match
      case Plan.RelOp(_, sources) =>
        Some(sources.map(source => Table(identity(source), Vector.empty)))
      case scan: Plan.TableScan => Some(Vector(Table(identity(scan), Vector.empty)))
      case _ => None

  private def covers(
      frame: SqlConvert.Frame,
      inner: SqlConvert.Frame,
      keys: Vector[(String, String)],
      aggregate: String,
  ): Boolean =
    (planned(frame.rows), planned(inner.rows)) match
      case (Some((outerNames, outer)), Some((_, innerPop))) =>
        fits(outer, innerPop, outerNames, keys, aggregate)
      case _ => false

  private def fits(
      outer: Pop,
      inner: Pop,
      outerNames: Vector[String],
      keys: Vector[(String, String)],
      aggregate: String,
  ): Boolean =
    val names = outer.scans.flatMap(_.names)
    if names.size != names.distinct.size || outerNames.size != outerNames.distinct.size then false
    else if !contained(inner.scans, outer.scans) || !contained(inner.filters, outer.filters) ||
      !contained(inner.joins, outer.joins)
    then false
    else
      val innerCols = inner.scans.flatMap(_.names).toSet
      val extraFilter = dropped(outer.filters, inner.filters).exists { (name, _) =>
        innerCols.contains(name)
      }
      val extraJoins = dropped(outer.joins, inner.joins)
      val extraScans = dropped(outer.scans, inner.scans)
      val allowed = keys.flatMap((outerName, innerName) => Vector(outerName, innerName)).toSet
      if extraFilter then false
      else if aggregate == "sum" && (extraScans.nonEmpty || extraJoins.nonEmpty) then false
      else
        extraJoins.forall { (left, right) =>
          val leftInner = innerCols.contains(left)
          val rightInner = innerCols.contains(right)
          if leftInner && rightInner then false
          else if !leftInner && !rightInner then true
          else allowed.contains(if leftInner then left else right)
        }

  private def contained[A](small: Vector[A], big: Vector[A]): Boolean =
    dropped(big, small).size == big.size - small.size

  private def dropped[A](items: Vector[A], gone: Vector[A]): Vector[A] =
    gone.foldLeft(items) { (left, item) =>
      val at = left.indexOf(item)
      if at < 0 then left else left.patch(at, Nil, 1)
    }

  private def planned(rows: Dataset[Row]): Option[(Vector[String], Pop)] =
    DatasetPlans.plan(rows) match
      case Plan.RelOp(rel, sources) =>
        // The scans of a tree read its sources from left to right.
        population(rel).filter(_._2.scans.size == sources.size).map { (names, pop) =>
          val scans =
            pop.scans.zip(sources).map((table, source) => Table(identity(source), table.names))
          (names, pop.copy(scans = scans))
        }
      case scan: Plan.TableScan => namedScan(scan.source.schema, identity(scan))
      case _ => None

  private def namedScan(
      fields: Vector[ColumnField],
      source: AnyRef,
  ): Option[(Vector[String], Pop)] =
    val names = fields.map(field => lower(field.name))
    if names.isEmpty || names.distinct.size != names.size then None
    else Some((names, Pop(Vector(Table(source, names)), Vector.empty, Vector.empty)))

  private def population(rel: Rel): Option[(Vector[String], Pop)] = rel match
    case scan: Rel.Scan => namedScan(scan.schema.fields, scan)
    case Rel.Filter(input, column, compare) =>
      population(input).flatMap { (names, pop) =>
        names.lift(column).map { name =>
          (names, pop.copy(filters = pop.filters :+ (name, compare)))
        }
      }
    case Rel.Join(left, right, leftKey, rightKey, _, false, JoinPlace.Wide, _) =>
      for
        (leftNames, leftPop) <- population(left)
        (rightNames, rightPop) <- population(right)
        leftName <- leftNames.lift(leftKey.ordinal)
        rightName <- rightNames.lift(rightKey.ordinal)
      yield
        val pair = if leftName <= rightName then (leftName, rightName) else (rightName, leftName)
        val names = leftNames ++ rightNames.patch(rightKey.ordinal, Nil, 1)
        val pop = Pop(
          leftPop.scans ++ rightPop.scans,
          leftPop.filters ++ rightPop.filters,
          leftPop.joins ++ rightPop.joins :+ pair,
        )
        (names, pop)
    case Rel.Project(input, spec, None) =>
      population(input).flatMap { (names, pop) =>
        val projected = spec.foldLeft(Option(Vector.empty[String])) { (acc, item) =>
          item._1 match
            case Expr.Col(source) =>
              acc.flatMap { found =>
                names
                  .lift(source)
                  .filter(sourceName => sameName(sourceName, item._2))
                  .map(found :+ _)
              }
            case _ => None
        }
        projected.map(namesOut => (namesOut, pop))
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
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => None
    case ColumnKind.Int32 | ColumnKind.Int64 => Some(ColumnKind.Int64)
    case ColumnKind.Float32 | ColumnKind.Float64 => Some(ColumnKind.Float64)
    case ColumnKind.Decimal(_, scale) =>
      Some(ColumnKind.Decimal(Decimal38.MaxPrecision, scale))
    case ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
      None

  private def extremum(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => false
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
        ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time =>
      true
    case ColumnKind.Bool | ColumnKind.Binary | ColumnKind.Uuid => false

  private def numeric(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => false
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
