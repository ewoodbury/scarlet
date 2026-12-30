package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.arithmetic.Division
import net.sf.jsqlparser.expression.operators.conditional.{AndExpression, OrExpression}
import net.sf.jsqlparser.expression.operators.relational.{Between, IsNullExpression}
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.*

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Group keys, then the measures the select asked for. A key may follow a measure. A ratio of two
 * sums is one float column. The output follows the select list, and the kernel still emits the
 * keys first. A bundle the existing kernels already run stays on those kernels. No keys is the one
 * global group. `count` of a column counts non-null values and stays zero when the group saw only
 * nulls. `count(*)` still counts rows. `avg` divides the sum by the present count as a float. An
 * integer average sums each value as a float, so a total past 2^63 does not wrap. That float sum
 * is not a later `sum`. A decimal sum stays exact and the quotient is a float. An average of no
 * present value is null. A decimal sum keeps the source scale, is null when no value was present,
 * and refuses a 19th digit. A decimal min or max keeps the source precision and scale, is null
 * when no value was present, and is not a classic bundle either. A date, timestamp, or time key,
 * and a min, max, or present count of one, also leave the classic bundle: the kernels group,
 * order, and count days, microseconds, and time-of-day micros, but they do not sum them. HAVING
 * filters that output. OR keeps a group when either side is true, including when the other side is
 * null. A fractional literal times a sum stays decimal. Dividing a sum by a fractional literal, or
 * dividing that product by another sum, is a float. `sum / sum` stays the float ratio.
 */
private[sql] object SqlGroup:
  /** `omitted` holds key indices a grouping set leaves out; they read NULL. */
  def prepare(
      plain: PlainSelect,
      keyOrdinals: List[Int],
      keyExprs: List[Expression],
      frame: SqlConvert.Frame,
      omitted: Set[Int] = Set.empty,
  ): SqlConvert.Prepared =
    val fallback = SqlGroupedSelect.prepare(plain, keyOrdinals, keyExprs, frame, omitted)
    if fallback.isDefined then return fallback.get
    val items = SqlConvert.itemsOf(plain)
    val classified = classify(items, keyOrdinals, keyExprs, frame)
    // A constant key hashes the same value for every group, so it need not ride the grouping
    // kernel. Drop it from the key list and re-attach it as a literal projection in its select
    // position. When every key is constant, keep the first one: `GROUP BY <constant>` over empty
    // input returns no rows, unlike a global aggregate.
    val dropped = droppedKeys(keyExprs) -- omitted
    val slots = classified.map {
      case Slot.Key(index, item) if omitted.contains(index) =>
        val ordinal = keyOrdinals.lift(index).getOrElse(refused())
        Slot.Null(
          SqlConvert.kindAt(frame, ordinal),
          aliasOf(item).getOrElse(
            SqlConvert.schema(frame).lift(ordinal).map(_.name).getOrElse(refused()),
          ),
          ordinal,
        )
      case Slot.Key(index, item) if dropped.contains(index) =>
        Slot.Const(
          keyExprs.lift(index).getOrElse(refused()),
          constLabel(item, keyOrdinals.lift(index).getOrElse(refused()), frame),
        )
      case other => other
    }
    val asked = slots.flatMap {
      case Slot.Agg(item) => List(item)
      case Slot.Quotient(_, left, right) => List(left, right)
      case Slot.Formula(formula, _) =>
        SqlFormula.sums(formula).map(expr => Asked(SqlConvert.Aggregate.Of("sum", expr), None))
      case Slot.Key(_, _) | Slot.Null(_, _, _) | Slot.Const(_, _) => Nil
    }
    val havingAsk = havingAsked(plain.getHaving)
    if asked.isEmpty && havingAsk.isEmpty then refused()
    if keyOrdinals.nonEmpty && (asked ::: havingAsk).count(isDistinctAsked) > 1 then
      throw ScarletFailure.user("a group has one distinct count")
    val (selectFrame, bounds) = bindAll(asked, frame)
    val countOnlySelect = countOnly(bounds)
    val (boundFrame, havingBounds) = bindAll(havingAsk, selectFrame)
    checkKinds(bounds ++ havingBounds, boundFrame)
    // A key that is integer arithmetic on a plain-column key and an integer literal is a function
    // of that base key. Group by the base key only, then recompute the derived key from the
    // grouped base column. HAVING still reads key positions, so it keeps every key.
    val derived: Map[Int, SqlGroupingSets.DerivedKey] =
      if plain.getHaving == null && omitted.isEmpty then
        SqlGroupingSets.derivedKeys(keyOrdinals, keyExprs, frame)
      else Map.empty[Int, SqlGroupingSets.DerivedKey]
    val retained = keyOrdinals.indices.filterNot(index =>
      derived.contains(index) || dropped.contains(index) || omitted.contains(index),
    )
    val retainedKeys = retained.flatMap(keyOrdinals.lift).toList
    val positions = retained.zipWithIndex.map((index, at) => index -> at).toMap
    val groupedDerived = derived.map((index, key) => index -> key.copy(base = positions(key.base)))
    val derivedNames = derived.keys.flatMap { index =>
      keyOrdinals.lift(index).flatMap { ordinal =>
        SqlConvert.schema(boundFrame).lift(ordinal).map(field => index -> field.name)
      }
    }.toMap
    val exact = exactMeasures(bounds)
    val classic =
      if isClassic(bounds, retainedKeys, boundFrame) && !countOnlySelect then
        Some(classicMeasures(bounds, retainedKeys))
      else None
    val hidden = exactMeasures(havingBounds)
    val measures = classic match
      case Some(bundle) if hidden.forall(bundle.contains) => bundle
      case _ => withHaving(exact, havingBounds) ++ lowSums(bounds ++ havingBounds)
    val grouped =
      boundFrame.copy(rows = SqlRel.group(boundFrame.rows, retainedKeys.toVector, measures))
    val fields = SqlConvert.schema(grouped)
    countColumn(fields, retainedKeys.size)
    val aligned = align(fields, retainedKeys.size, measures)
    val placedAt = placed(aligned, retainedKeys.size)
    val places = positions.flatMap((index, to) => keyOrdinals.lift(index).map(_ -> to))
    val at = keyedAt(placedAt, bounds, slots, fields, positions).copy(places = places)
    val pieces =
      outputPieces(slots, bounds, aligned, at, fields, positions, groupedDerived, derivedNames)
    val sums = sumArguments(bounds ++ havingBounds, at)
    val summed = grouped.copy(rows = SqlTotals.reuse(plain, grouped, sums))
    val (averaged, spec, havingAt) = attachAvgs(summed, pieces, at, bounds.flatMap(lowOf).toMap)
    val filtered = applyHaving(plain, averaged, boundFrame, havingAt)
    SqlConvert.Prepared.Rows(filtered.rows, spec, SqlConvert.Origin.Grouped(frame))

  /**
   * Each group key matches one select item, in any position. A division of two sums is one float
   * column. A fractional literal may scale one sum, or scale one sum and divide by another. A
   * select item that is neither a key, an aggregate, that ratio, nor that scaled sum is refused. A
   * key that is not selected is refused.
   */
  private def classify(
      items: List[SelectItem[?]],
      keyOrdinals: List[Int],
      keyExprs: List[Expression],
      frame: SqlConvert.Frame,
  ): List[Slot] =
    val paired = keyOrdinals.zip(keyExprs).zipWithIndex
    val (slotsRev, taken) = items.foldLeft((List.empty[Slot], Set.empty[Int])) {
      case ((acc, used), item) =>
        SqlConvert.aggregate(item) match
          case Some(kind) => (Slot.Agg(Asked(kind, aliasOf(item))) :: acc, used)
          case None =>
            val expr = SqlConvert.expressionOf(item)
            val found = paired.find { case ((ordinal, keyExpr), index) =>
              !used.contains(index) && SqlConvert.selectsKey(expr, ordinal, keyExpr, frame)
            }
            found match
              case Some((_, index)) => (Slot.Key(index, item) :: acc, used + index)
              case None =>
                quotient(expr) match
                  case Some((left, right)) =>
                    (Slot.Quotient(aliasOf(item), left, right) :: acc, used)
                  case None =>
                    SqlFormula.read(expr) match
                      case Some(formula) =>
                        (Slot.Formula(formula, aliasOf(item)) :: acc, used)
                      case None => refused()
    }
    if taken.size != keyOrdinals.size then refused()
    slotsRev.reverse

  /** Indices of the constant keys to drop. All-constant keeps the first key. */
  private def droppedKeys(keyExprs: List[Expression]): Set[Int] =
    val constant = keyExprs.zipWithIndex.collect {
      case (expr, index) if isConstantKey(expr) =>
        index
    }
    if constant.isEmpty || constant.size < keyExprs.size then constant.toSet
    else constant.drop(1).toSet

  /** A non-null literal: integer, decimal, or a date, timestamp, or time literal. */
  private def isConstantKey(expr: Expression): Boolean = SqlConvert.unwrap(expr) match
    case _: LongValue | _: DoubleValue => true
    case signed: SignedExpression =>
      signed.getExpression match
        case _: LongValue | _: DoubleValue => true
        case _ => false
    case value: StringValue => SqlDate.binds(value)
    case _ => false

  private def constLabel(item: SelectItem[?], ordinal: Int, frame: SqlConvert.Frame): String =
    aliasOf(item).getOrElse {
      SqlConvert.schema(frame).lift(ordinal).map(_.name).getOrElse(refused())
    }

  /** `sum(left) / sum(right)`. A fractional scale of a sum is [[SqlFormula]]. */
  private def quotient(expr: Expression): Option[(Asked, Asked)] = SqlConvert.unwrap(expr) match
    case div: Division =>
      sumCall(div.getLeftExpression).flatMap { left =>
        sumCall(div.getRightExpression).map(right => (left, right))
      }
    case _ => None

  private def sumCall(expr: Expression): Option[Asked] = SqlConvert.unwrap(expr) match
    case function: Function if sumFunction(function) =>
      SqlConvert.arguments(function) match
        case List(arg) => Some(Asked(SqlConvert.Aggregate.Of("sum", arg), None))
        case _ => None
    case _ => None

  private def sumFunction(function: Function): Boolean =
    val name = function.getName
    name != null && name.equalsIgnoreCase("sum") && !function.isDistinct &&
    !function.isUnique

  private enum Slot:
    case Key(index: Int, item: SelectItem[?])
    case Null(kind: ColumnKind, label: String, source: Int)
    case Const(expr: Expression, label: String)
    case Agg(asked: Asked)
    case Quotient(alias: Option[String], left: Asked, right: Asked)
    case Formula(formula: SqlFormula.Formula, alias: Option[String])

  private def aliasOf(item: SelectItem[?]): Option[String] =
    val alias = item.getAlias
    if alias != null && alias.getName != null && alias.getName.nonEmpty then Some(alias.getName)
    else None

  private def bindAll(
      asked: List[Asked],
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, List[Bound]) =
    val (finalFrame, boundRev) =
      asked.foldLeft((frame, List.empty[Bound])) { case ((current, acc), item) =>
        val (next, source) = sourceOf(item.kind, current)
        val integral = item.kind match
          case SqlConvert.Aggregate.Avg(_) =>
            source.map(SqlConvert.kindAt(next, _)).collect {
              case ColumnKind.Int32 => Integral.Narrow
              case ColumnKind.Int64 => Integral.Split
            }
          case _ => None
        (next, Bound(item.kind, item.alias, source, integral) :: acc)
      }
    (finalFrame, boundRev.reverse)

  private def sourceOf(
      kind: SqlConvert.Aggregate,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Option[Int]) = kind match
    case SqlConvert.Aggregate.Count => (frame, None)
    case SqlConvert.Aggregate.Present(expr) =>
      val (next, ordinal) = place(expr, frame)
      (next, Some(ordinal))
    case SqlConvert.Aggregate.Of(_, expr) =>
      val (next, ordinal) = place(expr, frame)
      (next, Some(ordinal))
    case SqlConvert.Aggregate.Avg(expr) =>
      val (next, ordinal) = place(expr, frame)
      SqlConvert.kindAt(next, ordinal) match
        case ColumnKind.Int64 =>
          val (upper, high) = next.bind(ColumnExpr.Half(ordinal, high = true))
          val (lower, _) = upper.bind(ColumnExpr.Half(ordinal, high = false))
          (lower, Some(high))
        case _ => (next, Some(ordinal))
    case SqlConvert.Aggregate.Distinct(expr) =>
      val (next, ordinal) = place(expr, frame)
      (next, Some(ordinal))

  /** A column stays put. Arithmetic, length, and the host replace append a compute. */
  private def place(expr: Expression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.plainColumn(expr, frame) match
      case Some(ordinal) => (frame, ordinal)
      case None => SqlExpr.side(expr, frame)

  private def checkKinds(bounds: List[Bound], frame: SqlConvert.Frame): Unit =
    bounds.foreach { bound =>
      bound.kind match
        case SqlConvert.Aggregate.Of("sum", _) => sumKind(frame, bound.source)
        case SqlConvert.Aggregate.Avg(_) => sumKind(frame, bound.source)
        case SqlConvert.Aggregate.Of("min", _) => extremeKind(frame, bound.source, "min")
        case SqlConvert.Aggregate.Of("max", _) => extremeKind(frame, bound.source, "max")
        case SqlConvert.Aggregate.Distinct(_) => distinctKind(frame, bound.source)
        case SqlConvert.Aggregate.Present(_) => presentKind(frame, bound.source)
        case SqlConvert.Aggregate.Count | SqlConvert.Aggregate.Of(_, _) => ()
    }

  private def sumKind(frame: SqlConvert.Frame, source: Option[Int]): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(refused())) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Decimal(_, _) =>
        ()
      case ColumnKind.Utf8 =>
        throw ScarletFailure.unsupported("sum of a string is not supported")
      case other => throw ScarletFailure.unsupported(s"sum of $other is not supported")

  private def extremeKind(frame: SqlConvert.Frame, source: Option[Int], which: String): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(refused())) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Time =>
        ()
      case other => throw ScarletFailure.unsupported(s"$which of $other is not supported")

  private def distinctKind(frame: SqlConvert.Frame, source: Option[Int]): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(refused())) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) |
          ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary |
          ColumnKind.Uuid =>
        ()
      case other => throw ScarletFailure.unsupported(s"distinct of $other is not supported")

  private def presentKind(frame: SqlConvert.Frame, source: Option[Int]): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(refused())) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
        ()
      case other => throw ScarletFailure.unsupported(s"count of $other is not supported")

  private val aggregateOrder: Vector[String] = Vector("count", "sum", "min", "max", "distinct")

  private def isClassic(
      bounds: List[Bound],
      keys: List[Int],
      frame: SqlConvert.Frame,
  ): Boolean =
    (keys.size == 1 || keys.size == 2) && forward(bounds.map(kernelName)) &&
      shared(bounds).size <= 1 && !bounds.exists(isAvg) && !sumDistinctGap(bounds) &&
      !bounds.exists(bound => decimalSource(frame, bound)) &&
      !bounds.exists(bound => temporalSource(frame, bound)) &&
      !keys.exists(ordinal => decimalKind(frame, ordinal)) &&
      !keys.exists(ordinal => temporalKind(frame, ordinal)) &&
      !keys.exists(ordinal => binaryOrUuidKind(frame, ordinal))

  private def decimalSource(frame: SqlConvert.Frame, bound: Bound): Boolean =
    bound.source.exists(ordinal => SqlConvert.decimalKind(SqlConvert.kindAt(frame, ordinal)))

  /** A temporal sum has no kernel, so a temporal key or source leaves the classic bundle. */
  private def temporalSource(frame: SqlConvert.Frame, bound: Bound): Boolean =
    bound.source.exists(ordinal => SqlConvert.temporalKind(SqlConvert.kindAt(frame, ordinal)))

  private def decimalKind(frame: SqlConvert.Frame, ordinal: Int): Boolean =
    SqlConvert.decimalKind(SqlConvert.kindAt(frame, ordinal))

  private def temporalKind(frame: SqlConvert.Frame, ordinal: Int): Boolean =
    SqlConvert.temporalKind(SqlConvert.kindAt(frame, ordinal))

  /** A binary or uuid classic bundle emits count only, so SQL aligns it as an exact list. */
  private def binaryOrUuidKind(frame: SqlConvert.Frame, ordinal: Int): Boolean =
    SqlConvert.kindAt(frame, ordinal) match
      case ColumnKind.Binary | ColumnKind.Uuid => true
      case _ => false

  private def forward(names: List[String]): Boolean =
    names
      .foldLeft(Option(0)) { (cursor, name) =>
        cursor.flatMap { at =>
          val found = aggregateOrder.indexWhere(candidate => candidate == name, at)
          if found < 0 then None else Some(found + 1)
        }
      }
      .isDefined

  private def shared(bounds: List[Bound]): List[Int] =
    bounds.flatMap { bound =>
      bound.kind match
        case SqlConvert.Aggregate.Of(name, _) if name == "sum" || name == "min" || name == "max" =>
          bound.source.toList
        case _ => Nil
    }

  private def sumDistinctGap(bounds: List[Bound]): Boolean =
    val hasSum = bounds.exists(named("sum"))
    val hasMin = bounds.exists(named("min"))
    val hasMax = bounds.exists(named("max"))
    hasSum && bounds.exists(isDistinct) && !(hasMin && hasMax)

  /** Every selected aggregate is `count(*)`, so no measure column is read. */
  private def countOnly(bounds: List[Bound]): Boolean =
    bounds.forall(bound => bound.kind == SqlConvert.Aggregate.Count)

  /** The aggregates a HAVING clause reads, as asked items. Unknown functions are left alone. */
  private def havingAsked(expr: Expression): List[Asked] =
    if expr == null then Nil
    else
      SqlConvert.unwrap(expr) match
        case function: Function =>
          val nested = SqlConvert.arguments(function).flatMap(havingAsked)
          havingAggregate(function).map(kind => Asked(kind, None)).toList ++ nested
        case isNull: IsNullExpression => havingAsked(isNull.getLeftExpression)
        case binary: BinaryExpression =>
          havingAsked(binary.getLeftExpression) ++ havingAsked(binary.getRightExpression)
        case not: NotExpression => havingAsked(not.getExpression)
        case between: Between =>
          havingAsked(between.getLeftExpression) ++
            havingAsked(between.getBetweenExpressionStart) ++
            havingAsked(between.getBetweenExpressionEnd)
        case signed: SignedExpression => havingAsked(signed.getExpression)
        case _ => Nil

  private def havingAggregate(function: Function): Option[SqlConvert.Aggregate] =
    val name = function.getName
    if name == null || function.isUnique then None
    else if function.isDistinct then
      if name.equalsIgnoreCase("count") && !SqlConvert.countStar(function) then
        SqlConvert.arguments(function) match
          case List(only) => Some(SqlConvert.Aggregate.Distinct(only))
          case _ => None
      else None
    else if name.equalsIgnoreCase("count") && SqlConvert.countStar(function) then
      Some(SqlConvert.Aggregate.Count)
    else if name.equalsIgnoreCase("count") then
      SqlConvert.arguments(function) match
        case List(only) => Some(SqlConvert.Aggregate.Present(only))
        case _ => None
    else if name.equalsIgnoreCase("avg") then
      SqlConvert.arguments(function) match
        case List(only) => Some(SqlConvert.Aggregate.Avg(only))
        case _ => None
    else if Set("sum", "min", "max").contains(name.toLowerCase(java.util.Locale.ROOT)) then
      SqlConvert.arguments(function) match
        case List(only) =>
          Some(SqlConvert.Aggregate.Of(name.toLowerCase(java.util.Locale.ROOT), only))
        case _ => None
    else None

  /** Adds the measures HAVING reads that the select list did not already ask for. */
  private def withHaving(measures: Vector[Measure], havingBounds: List[Bound]): Vector[Measure] =
    val extra = exactMeasures(havingBounds).filterNot(measures.contains)
    measures ++ extra.distinct

  private def classicMeasures(bounds: List[Bound], keys: List[Int]): Vector[Measure] =
    val column = shared(bounds).headOption.orElse(keys.headOption).getOrElse(refused())
    val bundle = Vector(Measure.Sum(column), Measure.Min(column), Measure.Max(column))
    distinctOrdinal(bounds) match
      case Some(ordinal) => bundle :+ Measure.Distinct(ordinal)
      case None => bundle

  private def exactMeasures(bounds: List[Bound]): Vector[Measure] =
    bounds.foldLeft(Vector.empty[Measure]) { (acc, bound) =>
      bound.kind match
        case SqlConvert.Aggregate.Count => acc
        case SqlConvert.Aggregate.Of("sum", _) =>
          acc :+ Measure.Sum(bound.source.getOrElse(refused()))
        case SqlConvert.Aggregate.Of("min", _) =>
          acc :+ Measure.Min(bound.source.getOrElse(refused()))
        case SqlConvert.Aggregate.Of("max", _) =>
          acc :+ Measure.Max(bound.source.getOrElse(refused()))
        case SqlConvert.Aggregate.Distinct(_) =>
          acc :+ Measure.Distinct(bound.source.getOrElse(refused()))
        case SqlConvert.Aggregate.Present(_) =>
          acc :+ Measure.Present(bound.source.getOrElse(refused()))
        case SqlConvert.Aggregate.Avg(_) =>
          val ordinal = bound.source.getOrElse(refused())
          // An integer average keeps its own sum, so the default names of later sums do not move.
          val summed =
            if bound.integral.isEmpty && hasSum(acc, ordinal) then acc
            else if bound.integral.isDefined && hasPresent(acc, ordinal) && hasSum(acc, ordinal)
            then acc
            else acc :+ Measure.Sum(ordinal)
          if hasPresent(summed, ordinal) then summed
          else summed :+ Measure.Present(ordinal)
        case SqlConvert.Aggregate.Of(_, _) => acc
    }

  /** Low half of a long average. [[sourceOf]] binds it right after the high half, its source. */
  private def lowOf(bound: Bound): Option[(Int, Int)] =
    if bound.integral.contains(Integral.Split) then bound.source.map(high => high -> (high + 1))
    else None

  /** Low-half sums follow every other measure, so they do not move a default output name. */
  private def lowSums(bounds: List[Bound]): Vector[Measure] =
    bounds.flatMap(lowOf).map((_, low) => Measure.Sum(low)).distinct.toVector

  private def hasSum(measures: Vector[Measure], ordinal: Int): Boolean =
    measures.exists {
      case Measure.Sum(column) => column == ordinal
      case Measure.Min(_) | Measure.Max(_) | Measure.Distinct(_) | Measure.Present(_) => false
    }

  private def hasPresent(measures: Vector[Measure], ordinal: Int): Boolean =
    measures.exists {
      case Measure.Present(column) => column == ordinal
      case Measure.Sum(_) | Measure.Min(_) | Measure.Max(_) | Measure.Distinct(_) => false
    }

  private def distinctOrdinal(bounds: List[Bound]): Option[Int] =
    bounds.collectFirst { case Bound(SqlConvert.Aggregate.Distinct(_), _, Some(ordinal), _) =>
      ordinal
    }

  private def countColumn(fields: Vector[ColumnField], keyCount: Int): Unit =
    fields.lift(keyCount) match
      case Some(field) if field.name == "count" => ()
      case _ => throw ScarletFailure.user("a group did not emit count")

  /**
   * Pairs each emitted measure with its output ordinal. A string bundle omits the sum column the
   * measure vector still carries.
   */
  private def align(
      fields: Vector[ColumnField],
      keyCount: Int,
      measures: Vector[Measure],
  ): List[(Measure, Int)] =
    val tail = fields.drop(keyCount + 1)
    val (pairedRev, _) = measures.zipWithIndex.foldLeft((List.empty[(Measure, Int)], 0)) {
      case ((acc, cursor), (measure, index)) =>
        val expected = measureName(measures, measure, index)
        if tail.lift(cursor).exists(_.name == expected) then
          ((measure, keyCount + 1 + cursor) :: acc, cursor + 1)
        else if isSum(measure) then (acc, cursor)
        else throw ScarletFailure.user(s"a group did not emit $expected")
    }
    pairedRev.reverse

  private def measureName(measures: Vector[Measure], measure: Measure, index: Int): String =
    val base = baseOf(measure)
    val earlier = measures.take(index).count(other => baseOf(other) == base)
    if earlier == 0 then base else s"$base${earlier + 1}"

  private def baseOf(measure: Measure): String = measure match
    case Measure.Sum(_) => "sum"
    case Measure.Min(_) => "min"
    case Measure.Max(_) => "max"
    case Measure.Distinct(_) => "distinct"
    case Measure.Present(_) => "present"

  private def isSum(measure: Measure): Boolean = measure match
    case Measure.Sum(_) => true
    case Measure.Min(_) | Measure.Max(_) | Measure.Distinct(_) | Measure.Present(_) => false

  private def placed(aligned: List[(Measure, Int)], keyCount: Int): AggAt =
    aligned.foldLeft(AggAt(keyCount, Map.empty, Map.empty, Map.empty, Map.empty)) {
      case (at, (measure, ordinal)) =>
        measure match
          case Measure.Sum(column) => at.copy(sum = put(at.sum, column, ordinal))
          case Measure.Min(column) => at.copy(min = put(at.min, column, ordinal))
          case Measure.Max(column) => at.copy(max = put(at.max, column, ordinal))
          case Measure.Present(column) => at.copy(present = put(at.present, column, ordinal))
          case Measure.Distinct(_) => at
    }

  private def put(columns: Map[Int, Int], key: Int, ordinal: Int): Map[Int, Int] =
    if columns.contains(key) then columns else columns.updated(key, ordinal)

  private def outputPieces(
      slots: List[Slot],
      bounds: List[Bound],
      aligned: List[(Measure, Int)],
      at: AggAt,
      fields: Vector[ColumnField],
      positions: Map[Int, Int],
      derived: Map[Int, SqlGroupingSets.DerivedKey],
      derivedNames: Map[Int, String],
  ): List[Piece] =
    val (piecesRev, left, _, _) = slots.foldLeft((List.empty[Piece], bounds, aligned, 0)) {
      case ((acc, pending, rest, avgs), Slot.Key(index, item)) =>
        val piece = derived.get(index) match
          case Some(key) =>
            Piece.Derived(key, aliasOf(item).getOrElse(derivedNames(index)))
          case None =>
            val at = positions(index)
            Piece.Col(
              at,
              aliasOf(item).getOrElse(fields.lift(at).map(_.name).getOrElse(refused())),
            )
        (piece :: acc, pending, rest, avgs)
      case ((acc, pending, rest, avgs), Slot.Null(kind, label, source)) =>
        (Piece.Null(kind, label, source) :: acc, pending, rest, avgs)
      case ((acc, pending, rest, avgs), Slot.Const(expr, label)) =>
        (Piece.Lit(expr, label) :: acc, pending, rest, avgs)
      case ((acc, bound :: pending, rest, avgs), Slot.Agg(_)) =>
        val (piece, leftMeasures, nextAvgs) = aggregatePiece(bound, rest, avgs, at, fields)
        (piece :: acc, pending, leftMeasures, nextAvgs)
      case ((_, Nil, _, _), Slot.Agg(_)) => refused()
      case (
            (acc, leftBound :: rightBound :: pending, rest, avgs),
            Slot.Quotient(alias, _, _),
          ) =>
        val piece = quotientPiece(leftBound, rightBound, alias)
        (piece :: acc, pending, rest, avgs)
      case ((_, _, _, _), Slot.Quotient(_, _, _)) => refused()
      case ((acc, pending, rest, avgs), Slot.Formula(formula, alias)) =>
        val (piece, leftBounds) = formulaPiece(formula, alias, pending)
        (piece :: acc, leftBounds, rest, avgs)
    }
    if left.nonEmpty then refused()
    piecesRev.reverse

  private def formulaPiece(
      formula: SqlFormula.Formula,
      alias: Option[String],
      pending: List[Bound],
  ): (Piece, List[Bound]) =
    val label = alias.getOrElse("value")
    formula match
      case SqlFormula.Formula.Over(_, divisor) =>
        pending match
          case bound :: rest => (Piece.Scaled(sourceOf(bound), divisor, true, label), rest)
          case Nil => refused()
      case SqlFormula.Formula.Times(_, factor) =>
        pending match
          case bound :: rest => (Piece.Scaled(sourceOf(bound), factor, false, label), rest)
          case Nil => refused()
      case SqlFormula.Formula.Share(_, _, factor) =>
        pending match
          case numer :: denom :: rest =>
            (Piece.Share(sourceOf(numer), sourceOf(denom), factor, label), rest)
          case _ => refused()

  private def sourceOf(bound: Bound): Int = bound.kind match
    case SqlConvert.Aggregate.Of("sum", _) => bound.source.getOrElse(refused())
    case _ => refused()

  private def quotientPiece(left: Bound, right: Bound, alias: Option[String]): Piece =
    (left.kind, right.kind) match
      case (SqlConvert.Aggregate.Of("sum", _), SqlConvert.Aggregate.Of("sum", _)) =>
        val leftSource = left.source.getOrElse(refused())
        val rightSource = right.source.getOrElse(refused())
        Piece.Quotient(leftSource, rightSource, alias.getOrElse("share"))
      case _ => refused()

  private def aggregatePiece(
      bound: Bound,
      rest: List[(Measure, Int)],
      avgs: Int,
      at: AggAt,
      fields: Vector[ColumnField],
  ): (Piece, List[(Measure, Int)], Int) = bound.kind match
    case SqlConvert.Aggregate.Count =>
      (Piece.Col(at.countAt, bound.alias.getOrElse("count")), rest, avgs)
    case SqlConvert.Aggregate.Present(_) =>
      val (ordinal, left) = takeOf(rest, "present", bound.source.getOrElse(refused()))
      (Piece.Col(ordinal, bound.alias.getOrElse("count")), left, avgs)
    case SqlConvert.Aggregate.Of(name, _) =>
      val (ordinal, left) =
        if name == "sum" then takeOf(rest, name, bound.source.getOrElse(refused()))
        else take(rest, name)
      val column = fields.lift(ordinal).map(_.name).getOrElse(name)
      (Piece.Col(ordinal, bound.alias.getOrElse(column)), left, avgs)
    case SqlConvert.Aggregate.Distinct(_) =>
      val (ordinal, left) = take(rest, "distinct")
      val column = fields.lift(ordinal).map(_.name).getOrElse("distinct")
      (Piece.Col(ordinal, bound.alias.getOrElse(column)), left, avgs)
    case SqlConvert.Aggregate.Avg(_) =>
      val source = bound.source.getOrElse(refused())
      val label = bound.alias.getOrElse(if avgs == 0 then "avg" else s"avg${avgs + 1}")
      (Piece.Avg(source, label), rest, avgs + 1)

  /** The `stem` measure of this source, not one an average ahead of it asked for. */
  private def takeOf(
      rest: List[(Measure, Int)],
      stem: String,
      source: Int,
  ): (Int, List[(Measure, Int)]) =
    takeAt(rest, stem)(measure => baseOf(measure) == stem && measure.source == source)

  private def take(rest: List[(Measure, Int)], stem: String): (Int, List[(Measure, Int)]) =
    takeAt(rest, stem)(baseOf(_) == stem)

  private def takeAt(rest: List[(Measure, Int)], stem: String)(
      wanted: Measure => Boolean,
  ): (Int, List[(Measure, Int)]) =
    val index = rest.indexWhere((measure, _) => wanted(measure))
    if index < 0 then throw ScarletFailure.user(s"a group did not emit $stem")
    rest.splitAt(index) match
      case (prefix, (_, ordinal) :: tail) => (ordinal, prefix ++ tail)
      case _ => throw ScarletFailure.user(s"a group did not emit $stem")

  private def attachAvgs(
      frame: SqlConvert.Frame,
      pieces: List[Piece],
      at: AggAt,
      lows: Map[Int, Int],
  ): (SqlConvert.Frame, Vector[(Int, String)], AggAt) =
    val (updated, divs) = pieces.foldLeft((frame, Map.empty[Int, Int])) {
      case ((current, found), Piece.Avg(source, _)) if !found.contains(source) =>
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
        val (divided, divOrdinal) = averageColumn(current, sumAt, lowAt, presentAt)
        (divided, found.updated(source, divOrdinal))
      case ((current, found), _) => (current, found)
    }
    val (withRatios, ratioAtRev, litKeysRev) =
      pieces.foldLeft((updated, List.empty[Int], List.empty[(String, Int, Option[Int])])) {
        case ((current, acc, lits), Piece.Quotient(left, right, _)) =>
          val (next, ordinal) = ratioColumn(current, left, right, at)
          (next, ordinal :: acc, lits)
        case ((current, acc, lits), Piece.Scaled(source, literal, divide, _)) =>
          val (next, ordinal) = scaleColumn(current, source, literal, divide, at)
          (next, ordinal :: acc, lits)
        case ((current, acc, lits), Piece.Share(numer, denom, factor, _)) =>
          val (next, ordinal) = shareColumn(current, numer, denom, factor, at)
          (next, ordinal :: acc, lits)
        case ((current, acc, lits), Piece.Null(kind, label, source)) =>
          val (next, ordinal) = SqlGroupingSets.nullColumn(current, kind)
          (next, ordinal :: acc, (label, ordinal, Some(source)) :: lits)
        case ((current, acc, lits), Piece.Derived(key, _)) =>
          val (next, ordinal) = derivedColumn(current, key)
          (next, ordinal :: acc, lits)
        case ((current, acc, lits), Piece.Lit(expr, label)) =>
          val (next, ordinal) = SqlExpr.side(expr, current)
          (next, ordinal :: acc, (label, ordinal, None) :: lits)
        case ((current, acc, lits), _) => (current, acc, lits)
      }
    val spec = pieces
      .foldLeft((Vector.empty[(Int, String)], ratioAtRev.reverse)) { (state, piece) =>
        val (built, pending) = state
        piece match
          case Piece.Col(ordinal, name) => (built :+ (ordinal, name), pending)
          case Piece.Null(_, name, _) =>
            pending match
              case ordinal :: tail => (built :+ (ordinal, name), tail)
              case Nil => throw ScarletFailure.user("a group did not emit a null key")
          case Piece.Lit(_, name) =>
            pending match
              case ordinal :: tail => (built :+ (ordinal, name), tail)
              case Nil =>
                throw ScarletFailure.user("a group did not emit a constant key")
          case Piece.Avg(source, name) =>
            val ordinal = divs.getOrElse(
              source,
              throw ScarletFailure.user("a group did not emit sum"),
            )
            (built :+ (ordinal, name), pending)
          case Piece.Quotient(_, _, name) =>
            pending match
              case ordinal :: tail => (built :+ (ordinal, name), tail)
              case Nil =>
                throw ScarletFailure.user("a group did not emit sum")
          case Piece.Scaled(_, _, _, name) =>
            pending match
              case ordinal :: tail => (built :+ (ordinal, name), tail)
              case Nil =>
                throw ScarletFailure.user("a group did not emit sum")
          case Piece.Share(_, _, _, name) =>
            pending match
              case ordinal :: tail => (built :+ (ordinal, name), tail)
              case Nil =>
                throw ScarletFailure.user("a group did not emit sum")
          case Piece.Derived(_, name) =>
            pending match
              case ordinal :: tail => (built :+ (ordinal, name), tail)
              case Nil => throw ScarletFailure.user("a group did not emit a derived key")
      }
      ._1
    val nulls = litKeysRev.collect { case (_, ordinal, Some(source)) => source -> ordinal }
    val keys = at.keys ++ litKeysRev.reverse.map((label, ordinal, _) => (label, ordinal))
    (withRatios, SqlConvert.uniqueNames(spec), at.copy(keys = keys, places = at.places ++ nulls))

  private def averageColumn(
      frame: SqlConvert.Frame,
      sumAt: Int,
      lowAt: Option[Int],
      presentAt: Int,
  ): (SqlConvert.Frame, Int) = lowAt match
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

  private def floatDiv(frame: SqlConvert.Frame, left: Int, right: Int): (SqlConvert.Frame, Int) =
    val (castLeft, leftOrdinal) = frame.bind(ColumnExpr.Cast(left, ColumnKind.Float64))
    val (castRight, rightOrdinal) = castLeft.bind(ColumnExpr.Cast(right, ColumnKind.Float64))
    castRight.bind(ColumnExpr.Div(leftOrdinal, rightOrdinal))

  private def ratioColumn(
      frame: SqlConvert.Frame,
      left: Int,
      right: Int,
      at: AggAt,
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
      at: AggAt,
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
      at: AggAt,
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
          case _ => refused()
      else
        key.op match
          case "add" => ColumnExpr.Add(litAt, key.base)
          case "sub" => ColumnExpr.Sub(litAt, key.base)
          case "mul" => ColumnExpr.Mul(litAt, key.base)
          case "div" => ColumnExpr.Div(litAt, key.base)
          case _ => refused()
    withLit.bind(expr)

  private def applyHaving(
      plain: PlainSelect,
      frame: SqlConvert.Frame,
      pre: SqlConvert.Frame,
      at: AggAt,
  ): SqlConvert.Frame =
    val expr = plain.getHaving
    if expr == null then frame else havingExpr(expr, frame, pre, at)

  private def havingExpr(
      expr: Expression,
      frame: SqlConvert.Frame,
      pre: SqlConvert.Frame,
      at: AggAt,
  ): SqlConvert.Frame = SqlConvert.unwrap(expr) match
    case and: AndExpression =>
      havingExpr(
        and.getRightExpression,
        havingExpr(and.getLeftExpression, frame, pre, at),
        pre,
        at,
      )
    case flag: (OrExpression | NotExpression | IsNullExpression) =>
      val (built, ordinal) = havingBool(flag, frame, pre, at)
      built.filter(ordinal, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
    case other => compare(other, frame, pre, at)

  /** A bool column. Nested AND and OR use the same three-valued compute as WHERE. */
  private def havingBool(
      expr: Expression,
      frame: SqlConvert.Frame,
      pre: SqlConvert.Frame,
      at: AggAt,
  ): (SqlConvert.Frame, Int) = SqlConvert.unwrap(expr) match
    case and: AndExpression =>
      val (leftFrame, leftAt) = havingBool(and.getLeftExpression, frame, pre, at)
      val (rightFrame, rightAt) = havingBool(and.getRightExpression, leftFrame, pre, at)
      rightFrame.bind(ColumnExpr.And(leftAt, rightAt))
    case or: OrExpression =>
      val (leftFrame, leftAt) = havingBool(or.getLeftExpression, frame, pre, at)
      val (rightFrame, rightAt) = havingBool(or.getRightExpression, leftFrame, pre, at)
      rightFrame.bind(ColumnExpr.Or(leftAt, rightAt))
    case not: NotExpression =>
      val (built, ordinal) = havingBool(not.getExpression, frame, pre, at)
      built.bind(ColumnExpr.Not(ordinal))
    case other => compareBool(other, frame, pre, at)

  private def compareBool(
      expr: Expression,
      frame: SqlConvert.Frame,
      pre: SqlConvert.Frame,
      at: AggAt,
  ): (SqlConvert.Frame, Int) =
    SqlConvert.unwrap(expr) match
      case isNull: IsNullExpression => nullFlag(isNull, frame, pre, at)
      case _ =>
        SqlPred.comparison(expr) match
          case Some((op, left, right)) => oneBool(op, left, right, frame, pre, at, expr)
          case None =>
            SqlConvert.unwrap(expr) match
              case _: net.sf.jsqlparser.expression.JdbcParameter =>
                throw ScarletFailure.unsupported("a sql parameter is not supported in HAVING")
              case other => SqlConvert.unsupported(other)

  private def nullFlag(
      isNull: IsNullExpression,
      frame: SqlConvert.Frame,
      pre: SqlConvert.Frame,
      at: AggAt,
  ): (SqlConvert.Frame, Int) =
    val inner = isNull.getLeftExpression
    if inner == null then SqlConvert.unsupported(isNull)
    val ordinal = resolveAgg(inner, pre, frame, at).getOrElse(SqlConvert.unsupported(isNull))
    val (flagged, flag) = frame.bind(ColumnExpr.IsNull(ordinal))
    if SqlPred.notNull(isNull) then flagged.bind(ColumnExpr.Not(flag)) else (flagged, flag)

  private def oneBool(
      op: CompareOp,
      left: Expression,
      right: Expression,
      frame: SqlConvert.Frame,
      pre: SqlConvert.Frame,
      at: AggAt,
      node: Expression,
  ): (SqlConvert.Frame, Int) =
    resolveAgg(left, pre, frame, at) match
      case Some(ordinal) => comparedBool(op, ordinal, right, frame, pre, node)
      case None =>
        resolveAgg(right, pre, frame, at) match
          case Some(ordinal) =>
            comparedBool(CompareOp.reflect(op), ordinal, left, frame, pre, node)
          case None => SqlConvert.unsupported(node)

  /** A literal compare. A null scalar stays unsupported here, rather than becoming false. */
  private def comparedBool(
      op: CompareOp,
      ordinal: Int,
      expr: Expression,
      frame: SqlConvert.Frame,
      pre: SqlConvert.Frame,
      node: Expression,
  ): (SqlConvert.Frame, Int) =
    val kind = SqlConvert.kindAt(frame, ordinal)
    val literal = SqlExpr.typedLiteral(expr, kind).orElse(keptLiteral(expr, pre, kind))
    literal match
      case Some(value) =>
        val (withLit, litAt) = frame.bind(ColumnExpr.Lit(value))
        withLit.bind(ColumnExpr.Compare(op, ordinal, litAt))
      case None => SqlConvert.unsupported(node)

  private def keptLiteral(
      expr: Expression,
      frame: SqlConvert.Frame,
      kind: ColumnKind,
  ): Option[ColumnLiteral] =
    SqlScalar.found(expr, frame, kind).collect { case SqlScalar.Found.Kept(value) =>
      value
    }

  private def compare(
      expr: Expression,
      frame: SqlConvert.Frame,
      pre: SqlConvert.Frame,
      at: AggAt,
  ): SqlConvert.Frame =
    SqlPred.comparison(expr) match
      case Some((op, left, right)) => oneCompare(op, left, right, frame, pre, at, expr)
      case None =>
        SqlConvert.unwrap(expr) match
          case _: net.sf.jsqlparser.expression.JdbcParameter =>
            throw ScarletFailure.unsupported("a sql parameter is not supported in HAVING")
          case other => SqlConvert.unsupported(other)

  private def oneCompare(
      op: CompareOp,
      left: Expression,
      right: Expression,
      frame: SqlConvert.Frame,
      pre: SqlConvert.Frame,
      at: AggAt,
      node: Expression,
  ): SqlConvert.Frame =
    resolveAgg(left, pre, frame, at) match
      case Some(ordinal) =>
        compared(op, ordinal, right, frame, pre)
      case None =>
        resolveAgg(right, pre, frame, at) match
          case Some(ordinal) =>
            compared(CompareOp.reflect(op), ordinal, left, frame, pre)
          case None => SqlConvert.unsupported(node)

  /**
   * A literal uses the aggregate's kind. An uncorrelated scalar keeps the cell it returned. A
   * decimal cell compared with a float cell is a compute, because the column filter does not
   * widen.
   */
  private def compared(
      op: CompareOp,
      ordinal: Int,
      expr: Expression,
      frame: SqlConvert.Frame,
      pre: SqlConvert.Frame,
  ): SqlConvert.Frame =
    val kind = SqlConvert.kindAt(frame, ordinal)
    SqlExpr.typedLiteral(expr, kind) match
      case Some(value) => frame.filter(ordinal, ColumnCompare(op, value))
      case None =>
        SqlScalar.found(expr, pre, kind) match
          case Some(found) => SqlScalar.apply(frame, ordinal, op, found)
          case None => SqlConvert.unsupported(SqlConvert.unwrap(expr))

  private def resolveAgg(
      expr: Expression,
      pre: SqlConvert.Frame,
      post: SqlConvert.Frame,
      at: AggAt,
  ): Option[Int] = SqlConvert.unwrap(expr) match
    case function: Function =>
      functionOrdinal(function, pre, at).orElse {
        if knownAggregate(function) then SqlConvert.unsupported(function) else None
      }
    case column: Column => columnAggregate(column, pre, post, at)
    case _ => None

  private def functionOrdinal(
      function: Function,
      pre: SqlConvert.Frame,
      at: AggAt,
  ): Option[Int] =
    val name = function.getName
    if name == null || function.isDistinct || function.isUnique then None
    else if name.equalsIgnoreCase("count") && SqlConvert.countStar(function) then Some(at.countAt)
    else if name.equalsIgnoreCase("count") then mapped(function, pre, at.present)
    else if name.equalsIgnoreCase("sum") then
      mapped(function, pre, at.sum).orElse(matchedArg(function, at))
    else if name.equalsIgnoreCase("min") then mapped(function, pre, at.min)
    else if name.equalsIgnoreCase("max") then mapped(function, pre, at.max)
    else None

  private def mapped(
      function: Function,
      pre: SqlConvert.Frame,
      columns: Map[Int, Int],
  ): Option[Int] =
    val args = SqlConvert.arguments(function)
    if args.size == 1 then
      args.headOption.flatMap(expr => SqlConvert.plainColumn(expr, pre).flatMap(columns.get))
    else None

  /** `sum(price * qty)` matches the select's sum of that same product. */
  private def matchedArg(function: Function, at: AggAt): Option[Int] =
    SqlConvert.arguments(function) match
      case List(arg) =>
        at.sumArgs.collectFirst {
          case (expr, ordinal) if SqlFormula.same(expr, arg) =>
            ordinal
        }
      case _ => None

  private def knownAggregate(function: Function): Boolean =
    val name = function.getName
    name != null && (name.equalsIgnoreCase("count") || name.equalsIgnoreCase("sum") ||
      name.equalsIgnoreCase("min") || name.equalsIgnoreCase("max") ||
      name.equalsIgnoreCase("avg"))

  /** A qualified column is the key it names, not another key or alias with the same name. */
  private def columnAggregate(
      column: Column,
      pre: SqlConvert.Frame,
      post: SqlConvert.Frame,
      at: AggAt,
  ): Option[Int] =
    val name = column.getColumnName
    val source = SqlFrom.qualified(pre, column)
    if name == null then None
    else if SqlFrom.isQualified(column) then source.flatMap(at.places.get)
    else
      at.keys
        .collectFirst { case (label, ordinal) if label.equalsIgnoreCase(name) => ordinal }
        .orElse(aggregateColumn(name, post, at))

  private def aggregateColumn(name: String, post: SqlConvert.Frame, at: AggAt): Option[Int] =
    val fields = SqlConvert.schema(post)
    val found = fields.indexWhere(field => field.name.equalsIgnoreCase(name))
    if found < 0 then None
    else if found == at.countAt || at.sum.values.exists(ordinal => ordinal == found) ||
      at.min.values.exists(ordinal => ordinal == found) ||
      at.max.values.exists(ordinal => ordinal == found) ||
      at.present.values.exists(ordinal => ordinal == found)
    then Some(found)
    else None

  private def kernelName(bound: Bound): String = bound.kind match
    case SqlConvert.Aggregate.Count => "count"
    case SqlConvert.Aggregate.Present(_) => "present"
    case SqlConvert.Aggregate.Of(name, _) => name
    case SqlConvert.Aggregate.Distinct(_) => "distinct"
    case SqlConvert.Aggregate.Avg(_) => "avg"

  private def named(name: String)(bound: Bound): Boolean = bound.kind match
    case SqlConvert.Aggregate.Of(found, _) => found == name
    case SqlConvert.Aggregate.Count | SqlConvert.Aggregate.Present(_) |
        SqlConvert.Aggregate.Distinct(_) | SqlConvert.Aggregate.Avg(_) =>
      false

  private def isAvg(bound: Bound): Boolean = bound.kind match
    case SqlConvert.Aggregate.Avg(_) => true
    case SqlConvert.Aggregate.Count | SqlConvert.Aggregate.Present(_) |
        SqlConvert.Aggregate.Of(_, _) | SqlConvert.Aggregate.Distinct(_) =>
      false

  private def isDistinct(bound: Bound): Boolean = bound.kind match
    case SqlConvert.Aggregate.Distinct(_) => true
    case SqlConvert.Aggregate.Count | SqlConvert.Aggregate.Present(_) |
        SqlConvert.Aggregate.Of(_, _) | SqlConvert.Aggregate.Avg(_) =>
      false

  private def isDistinctAsked(asked: Asked): Boolean = asked.kind match
    case SqlConvert.Aggregate.Distinct(_) => true
    case SqlConvert.Aggregate.Count | SqlConvert.Aggregate.Present(_) |
        SqlConvert.Aggregate.Of(_, _) | SqlConvert.Aggregate.Avg(_) =>
      false

  private def refused(): Nothing =
    throw ScarletFailure.user(
      "a grouped select lists the keys, then count, sum, min, max, and count(distinct)",
    )

  private final case class Asked(kind: SqlConvert.Aggregate, alias: Option[String])

  private final case class Bound(
      kind: SqlConvert.Aggregate,
      alias: Option[String],
      source: Option[Int],
      integral: Option[Integral] = None,
  )

  /** How an average adds an integer input: as it is, or as the two halves of a long. */
  private enum Integral:
    case Narrow, Split

  private final case class AggAt(
      countAt: Int,
      sum: Map[Int, Int],
      min: Map[Int, Int],
      max: Map[Int, Int],
      present: Map[Int, Int],
      sumArgs: List[(Expression, Int)] = Nil,
      keys: List[(String, Int)] = Nil,
      places: Map[Int, Int] = Map.empty,
  )

  private enum Piece:
    case Col(at: Int, label: String)
    case Null(kind: ColumnKind, label: String, source: Int)
    case Lit(expr: Expression, label: String)
    case Avg(from: Int, label: String)
    case Quotient(left: Int, right: Int, label: String)
    case Scaled(source: Int, literal: Expression, divide: Boolean, label: String)
    case Share(numer: Int, denom: Int, factor: Expression, label: String)
    case Derived(key: SqlGroupingSets.DerivedKey, label: String)

  private def sumArguments(bounds: List[Bound], at: AggAt): List[(Expression, Int)] =
    bounds.flatMap { bound =>
      bound.kind match
        case SqlConvert.Aggregate.Of("sum", expr) =>
          bound.source.flatMap(source => at.sum.get(source)).toList.map(ordinal => (expr, ordinal))
        case _ => Nil
    }

  private def keyedAt(
      base: AggAt,
      bounds: List[Bound],
      slots: List[Slot],
      fields: Vector[ColumnField],
      positions: Map[Int, Int],
  ): AggAt =
    base.copy(
      sumArgs = sumArguments(bounds, base),
      keys = keyColumns(slots, fields, positions),
    )

  private def keyColumns(
      slots: List[Slot],
      fields: Vector[ColumnField],
      positions: Map[Int, Int],
  ): List[(String, Int)] =
    slots.collect {
      case Slot.Key(index, item) if positions.contains(index) =>
        val at = positions(index)
        aliasOf(item).getOrElse(fields.lift(at).map(_.name).getOrElse(refused())) -> at
    }
