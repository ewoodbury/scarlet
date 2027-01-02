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
 * global group. `count` of a column counts non-null values; `count(*)` counts rows. `avg` divides
 * the sum by the present count as a float. A grouped decimal average, including a rollup total,
 * divides that exact sum once. A global average casts the decimal sum to double first. A decimal
 * sum, min, or max keeps the source kind and is null when no value was present; a decimal average
 * is a float. A date, timestamp, or time key, and a min, max, or present count of one, also leave
 * the classic bundle. HAVING filters that output; OR keeps a group when either side is true,
 * including when the other side is null. A fractional literal times a sum stays decimal; dividing
 * a sum by a literal or sum ratio stays float.
 */
private[sql] object SqlGroup:
  /** `omitted` holds key indices a grouping set leaves out; they read NULL. */
  def prepare(
      plain: PlainSelect,
      keyOrdinals: List[Int],
      keyExprs: List[Expression],
      frame: SqlConvert.Frame,
      omitted: Set[Int] = Set.empty,
      once: Boolean = false,
  ): SqlConvert.Prepared =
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
    val (pieces, explicit) =
      SqlGroupOutput.outputPieces(
        slots,
        bounds,
        aligned,
        at,
        fields,
        positions,
        groupedDerived,
        derivedNames,
      )
    val sums = sumArguments(bounds ++ havingBounds, at)
    val summed = grouped.copy(rows = SqlTotals.reuse(plain, grouped, sums))
    val (averaged, spec, havingAt) =
      SqlGroupOutput.attachAvgs(
        summed,
        pieces,
        at,
        bounds.flatMap(lowOf).toMap,
        once,
        explicit,
      )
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

  private[sql] enum Slot:
    case Key(index: Int, item: SelectItem[?])
    case Null(kind: ColumnKind, label: String, source: Int)
    case Const(expr: Expression, label: String)
    case Agg(asked: Asked)
    case Quotient(alias: Option[String], left: Asked, right: Asked)
    case Formula(formula: SqlFormula.Formula, alias: Option[String])

  private[sql] def aliasOf(item: SelectItem[?]): Option[String] =
    val alias = item.getAlias
    if alias == null then None
    else
      val label = SqlNames.alias(alias)
      if label != null && label.nonEmpty then Some(label) else None

  private def bindAll(
      asked: List[Asked],
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, List[Bound]) =
    val (finalFrame, boundRev) =
      asked.foldLeft((frame, List.empty[Bound])) { case ((current, acc), item) =>
        val (next, source, filter, orders) = sourceOf(item.kind, current)
        val integral = item.kind match
          case SqlConvert.Aggregate.Avg(_) =>
            source.map(SqlConvert.kindAt(next, _)).collect {
              case ColumnKind.Int32 => Integral.Narrow
              case ColumnKind.Int64 => Integral.Split
            }
          case _ => None
        (next, Bound(item.kind, item.alias, source, integral, filter, orders) :: acc)
      }
    (finalFrame, boundRev.reverse)

  private def sourceOf(
      kind: SqlConvert.Aggregate,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Option[Int], Option[Int], Vector[(Int, Boolean, Boolean)]) = kind match
    case SqlConvert.Aggregate.Count => (frame, None, None, Vector.empty)
    case SqlConvert.Aggregate.Present(expr) =>
      val (next, ordinal) = place(expr, frame)
      SqlConvert.kindAt(next, ordinal) match
        case _: ColumnKind.Nested =>
          // The groups count numbers, so a 1 stands for each struct, list or map.
          val (flagged, absent) = next.bind(ColumnExpr.IsNull(ordinal))
          val (counted, one) = flagged.bind(ColumnExpr.Lit(ColumnLiteral.Int32(1)))
          val (marked, mark) = counted.bind(ColumnExpr.Case(absent, None, Some(one)))
          (marked, Some(mark), None, Vector.empty)
        case _ => (next, Some(ordinal), None, Vector.empty)
    case SqlConvert.Aggregate.Of(_, expr) =>
      val (next, ordinal) = place(expr, frame)
      (next, Some(ordinal), None, Vector.empty)
    case SqlConvert.Aggregate.Avg(expr) =>
      val (next, ordinal) = place(expr, frame)
      SqlConvert.kindAt(next, ordinal) match
        case ColumnKind.Int64 =>
          val (upper, high) = next.bind(ColumnExpr.Half(ordinal, high = true))
          val (lower, _) = upper.bind(ColumnExpr.Half(ordinal, high = false))
          (lower, Some(high), None, Vector.empty)
        case _ => (next, Some(ordinal), None, Vector.empty)
    case SqlConvert.Aggregate.Spread(expr, _, _) =>
      val (next, ordinal) = place(expr, frame)
      (next, Some(ordinal), None, Vector.empty)
    case SqlConvert.Aggregate.Distinct(expr) =>
      val (next, ordinal) = place(expr, frame)
      (next, Some(ordinal), None, Vector.empty)
    case SqlConvert.Aggregate.Pick(_, expr, filter) =>
      val (next, ordinal) = place(expr, frame)
      filter match
        case Some(condition) =>
          val (after, when) = place(condition, next)
          (after, Some(ordinal), Some(when), Vector.empty)
        case None => (next, Some(ordinal), None, Vector.empty)
    case SqlConvert.Aggregate.StringAgg(expr, _, orders) =>
      val (withValue, source) = place(expr, frame)
      val (withOrders, boundOrders) =
        orders.foldLeft((withValue, Vector.empty[(Int, Boolean, Boolean)])) {
          case ((current, found), (orderExpr, descending, nullsFirst)) =>
            val (next, ordinal) = place(orderExpr, current)
            (next, found :+ (ordinal, descending, nullsFirst))
        }
      (withOrders, Some(source), None, boundOrders)
    case SqlConvert.Aggregate.Quantile(_, expr, _, _, _) =>
      val (next, ordinal) = place(expr, frame)
      (next, Some(ordinal), None, Vector.empty)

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
        case SqlConvert.Aggregate.Spread(_, sample, root) =>
          spreadKind(frame, bound.source, SqlConvert.spreadLabel(sample, root))
        case SqlConvert.Aggregate.Of("min", _) => extremeKind(frame, bound.source, "min")
        case SqlConvert.Aggregate.Of("max", _) => extremeKind(frame, bound.source, "max")
        case SqlConvert.Aggregate.Distinct(_) => distinctKind(frame, bound.source)
        case SqlConvert.Aggregate.Present(_) => presentKind(frame, bound.source)
        case SqlConvert.Aggregate.Pick(name, _, _) =>
          pickKind(frame, bound.source, name)
          bound.filter.foreach { ordinal =>
            SqlConvert.kindAt(frame, ordinal) match
              case ColumnKind.Bool => ()
              case other =>
                throw ScarletFailure.unsupported(
                  s"${name.toLowerCase(java.util.Locale.ROOT)} filter of ${other.label} is not supported",
                )
          }
        case SqlConvert.Aggregate.StringAgg(_, _, _) =>
          stringAggKind(frame, bound.source)
          bound.orders.foreach((ordinal, _, _) => orderKind(frame, ordinal))
        case SqlConvert.Aggregate.Quantile(name, _, _, _, _) =>
          quantileKind(frame, bound.source, name)
        case SqlConvert.Aggregate.Count | SqlConvert.Aggregate.Of(_, _) => ()
    }

  private def pickKind(frame: SqlConvert.Frame, source: Option[Int], name: String): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(refused())) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Time =>
        ()
      case other => throw ScarletFailure.unsupported(s"$name of ${other.label} is not supported")

  private def stringAggKind(frame: SqlConvert.Frame, source: Option[Int]): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(refused())) match
      case ColumnKind.Utf8 => ()
      case other =>
        throw ScarletFailure.unsupported(s"string_agg of ${other.label} is not supported")

  private def orderKind(frame: SqlConvert.Frame, ordinal: Int): Unit =
    SqlConvert.kindAt(frame, ordinal) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Bool | ColumnKind.Date |
          ColumnKind.Timestamp | ColumnKind.Time =>
        ()
      case other =>
        throw ScarletFailure.unsupported(s"string_agg order of ${other.label} is not supported")

  private def quantileKind(frame: SqlConvert.Frame, source: Option[Int], name: String): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(refused())) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time =>
        ()
      case ColumnKind.Decimal(precision, _) if precision <= 18 => ()
      case other =>
        throw ScarletFailure.unsupported(s"$name of ${other.label} is not supported")

  private def sumKind(frame: SqlConvert.Frame, source: Option[Int]): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(refused())) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Decimal(_, _) =>
        ()
      case ColumnKind.Utf8 =>
        throw ScarletFailure.unsupported("sum of a string is not supported")
      case other => throw ScarletFailure.unsupported(s"sum of ${other.label} is not supported")

  private def spreadKind(
      frame: SqlConvert.Frame,
      source: Option[Int],
      which: String,
  ): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(refused())) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Decimal(_, _) =>
        ()
      case other => throw ScarletFailure.unsupported(s"$which of ${other.label} is not supported")

  private def extremeKind(frame: SqlConvert.Frame, source: Option[Int], which: String): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(refused())) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Time =>
        ()
      case other => throw ScarletFailure.unsupported(s"$which of ${other.label} is not supported")

  private def distinctKind(frame: SqlConvert.Frame, source: Option[Int]): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(refused())) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) |
          ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary |
          ColumnKind.Uuid =>
        ()
      case other =>
        throw ScarletFailure.unsupported(s"distinct of ${other.label} is not supported")

  private def presentKind(frame: SqlConvert.Frame, source: Option[Int]): Unit =
    SqlConvert.kindAt(frame, source.getOrElse(refused())) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
        ()
      case other => throw ScarletFailure.unsupported(s"count of ${other.label} is not supported")

  private val aggregateOrder: Vector[String] = Vector("count", "sum", "min", "max", "distinct")

  private def isClassic(
      bounds: List[Bound],
      keys: List[Int],
      frame: SqlConvert.Frame,
  ): Boolean =
    (keys.size == 1 || keys.size == 2) && forward(bounds.map(kernelName)) &&
      shared(bounds).size <= 1 && !bounds.exists(isAvg) && !bounds.exists(isSpread) &&
      !sumDistinctGap(bounds) &&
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
        case analytic: AnalyticExpression if SqlQuantile.nameOf(analytic).isDefined =>
          SqlQuantile
            .of(analytic)
            .map { call =>
              Asked(
                SqlConvert.Aggregate.Quantile(
                  call.name,
                  call.value,
                  call.probability,
                  call.discrete,
                  call.descending,
                ),
                None,
              )
            }
            .toList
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
    else if SqlConvert.pickName(name).isDefined then
      SqlConvert.arguments(function) match
        case List(only) =>
          Some(SqlConvert.Aggregate.Pick(SqlConvert.pickName(name).getOrElse(name), only, None))
        case _ => None
    else if SqlConvert.spreadOf(name).isDefined then
      SqlConvert.arguments(function) match
        case List(only) =>
          val (sample, root) = SqlConvert.spreadOf(name).getOrElse((true, true))
          Some(SqlConvert.Aggregate.Spread(only, sample, root))
        case _ => None
    else if SqlQuantile.nameOf(function).isDefined then
      val call = SqlQuantile.of(function).getOrElse(SqlConvert.unsupported(function))
      Some(
        SqlConvert.Aggregate.Quantile(
          call.name,
          call.value,
          call.probability,
          call.discrete,
          call.descending,
        ),
      )
    else if Set("sum", "min", "max").contains(name.toLowerCase(java.util.Locale.ROOT)) then
      SqlConvert.arguments(function) match
        case List(only) =>
          Some(SqlConvert.Aggregate.Of(name.toLowerCase(java.util.Locale.ROOT), only))
        case _ => None
    else if Set("string_agg", "listagg").contains(
        name.toLowerCase(java.util.Locale.ROOT),
      )
    then
      val spec = SqlConvert.stringAggSpec(function)
      Some(SqlConvert.Aggregate.StringAgg(spec.value, spec.separator, spec.orders))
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
        case SqlConvert.Aggregate.Pick(name, _, _) =>
          val how = SqlConvert.pickKind(name).getOrElse(refused())
          acc :+ Measure.Pick(bound.source.getOrElse(refused()), how, bound.filter)
        case SqlConvert.Aggregate.Present(_) =>
          acc :+ Measure.Present(bound.source.getOrElse(refused()))
        case SqlConvert.Aggregate.Spread(_, sample, root) =>
          val ordinal = bound.source.getOrElse(refused())
          val measure =
            if root then Measure.StdDev(ordinal, sample) else Measure.Variance(ordinal, sample)
          acc :+ measure
        case SqlConvert.Aggregate.StringAgg(_, separator, _) =>
          acc :+ Measure.StringAgg(
            bound.source.getOrElse(refused()),
            separator,
            bound.orders,
        case SqlConvert.Aggregate.Quantile(name, _, probability, discrete, descending) =>
          acc :+ Measure.Quantile(
            bound.source.getOrElse(refused()),
            probability,
            discrete,
            descending,
            name,
          )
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
      case Measure.Min(_) | Measure.Max(_) | Measure.Distinct(_) | Measure.Present(_) |
          Measure.StdDev(_, _) | Measure.Variance(_, _) | Measure.Pick(_, _, _) | Measure.StringAgg(_, _, _) | Measure.Quantile(_, _, _, _, _) =>
        false
    }

  private def hasPresent(measures: Vector[Measure], ordinal: Int): Boolean =
    measures.exists {
      case Measure.Present(column) => column == ordinal
      case Measure.Sum(_) | Measure.Min(_) | Measure.Max(_) | Measure.Distinct(_) |
          Measure.StdDev(_, _) | Measure.Variance(_, _) | Measure.Pick(_, _, _) | Measure.StringAgg(_, _, _) | Measure.Quantile(_, _, _, _, _) =>
        false
    }

  private def distinctOrdinal(bounds: List[Bound]): Option[Int] =
    bounds.collectFirst { case Bound(SqlConvert.Aggregate.Distinct(_), _, Some(ordinal), _, _, _) =>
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

  private[sql] def baseOf(measure: Measure): String = measure match
    case Measure.Sum(_) => "sum"
    case Measure.Min(_) => "min"
    case Measure.Max(_) => "max"
    case Measure.Distinct(_) => "distinct"
    case Measure.Present(_) => "present"
    case Measure.StdDev(_, sample) => if sample then "stddev_samp" else "stddev_pop"
    case Measure.Variance(_, sample) => if sample then "var_samp" else "var_pop"
    case Measure.Pick(_, how, _) => SqlConvert.pickLabel(how)
    case Measure.StringAgg(_, _, _) => "string_agg"
    case Measure.Quantile(_, _, _, _, label) => label

  private def isSum(measure: Measure): Boolean = measure match
    case Measure.Sum(_) => true
    case Measure.Min(_) | Measure.Max(_) | Measure.Distinct(_) | Measure.Present(_) |
        Measure.StdDev(_, _) | Measure.Variance(_, _) | Measure.Pick(_, _, _) | Measure.StringAgg(_, _, _) | Measure.Quantile(_, _, _, _, _) =>
      false

  private def placed(aligned: List[(Measure, Int)], keyCount: Int): AggAt =
    aligned.foldLeft(AggAt(keyCount, Map.empty, Map.empty, Map.empty, Map.empty)) {
      case (at, (measure, ordinal)) =>
        measure match
          case Measure.Sum(column) => at.copy(sum = put(at.sum, column, ordinal))
          case Measure.Min(column) => at.copy(min = put(at.min, column, ordinal))
          case Measure.Max(column) => at.copy(max = put(at.max, column, ordinal))
          case Measure.Present(column) => at.copy(present = put(at.present, column, ordinal))
          case Measure.Distinct(column) => at.copy(distinct = put(at.distinct, column, ordinal))
          case Measure.StdDev(column, sample) =>
            at.copy(spread = putSpread(at.spread, (column, sample, true), ordinal))
          case Measure.Variance(column, sample) =>
            at.copy(spread = putSpread(at.spread, (column, sample, false), ordinal))
          case Measure.Pick(column, how, _) =>
            at.copy(pick = putPick(at.pick, (column, how), ordinal))
          case Measure.StringAgg(column, separator, orders) =>
            at.copy(stringAgg = putStringAgg(at.stringAgg, (column, separator, orders), ordinal))
          case Measure.Quantile(column, probability, discrete, descending, _) =>
            at.copy(
              quantiles =
                putQuantile(at.quantiles, (column, probability, discrete, descending), ordinal),
            )
    }

  private def putStringAgg(
      columns: Map[(Int, Option[String], Vector[(Int, Boolean, Boolean)]), Int],
      key: (Int, Option[String], Vector[(Int, Boolean, Boolean)]),
      ordinal: Int,
  ): Map[(Int, Option[String], Vector[(Int, Boolean, Boolean)]), Int] =
    if columns.contains(key) then columns else columns.updated(key, ordinal)

  private def putQuantile(
      columns: Map[(Int, Double, Boolean, Boolean), Int],
      key: (Int, Double, Boolean, Boolean),
      ordinal: Int,
  ): Map[(Int, Double, Boolean, Boolean), Int] =
    if columns.contains(key) then columns else columns.updated(key, ordinal)

  private def putSpread(
      columns: Map[(Int, Boolean, Boolean), Int],
      key: (Int, Boolean, Boolean),
      ordinal: Int,
  ): Map[(Int, Boolean, Boolean), Int] =
    if columns.contains(key) then columns else columns.updated(key, ordinal)

  private def putPick(
      columns: Map[(Int, PickKind), Int],
      key: (Int, PickKind),
      ordinal: Int,
  ): Map[(Int, PickKind), Int] =
    if columns.contains(key) then columns else columns.updated(key, ordinal)

  private def put(columns: Map[Int, Int], key: Int, ordinal: Int): Map[Int, Int] =
    if columns.contains(key) then columns else columns.updated(key, ordinal)

  private def applyHaving(
      plain: PlainSelect,
      frame: SqlConvert.Frame,
      pre: SqlConvert.Frame,
      at: AggAt,
  ): SqlConvert.Frame =
    val expr = plain.getHaving
    if expr == null then frame else havingExpr(expr, frame, pre, at.copy(select = Some(plain)))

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
    case value: BooleanValue =>
      if value.getValue then frame else SqlParams.nothing(frame)
    case _: NullValue => SqlParams.nothing(frame)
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
    case value: BooleanValue =>
      frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(value.getValue)))
    case _: NullValue => SqlParams.unknownBool(frame)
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
              case other if SqlUserCall.contains(other) =>
                SqlHavingUser.postSide(other, frame, pre, at)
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
          case other if SqlUserCall.contains(other) =>
            val (built, ordinal) = SqlHavingUser.postSide(other, frame, pre, at)
            built.filter(ordinal, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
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
          case None if SqlUserCall.contains(left) || SqlUserCall.contains(right) =>
            SqlHavingUser.postCompare(op, left, right, frame, pre, at)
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

  private[sql] def resolveAgg(
      expr: Expression,
      pre: SqlConvert.Frame,
      post: SqlConvert.Frame,
      at: AggAt,
  ): Option[Int] = SqlConvert.unwrap(expr) match
    case function: Function =>
      functionOrdinal(function, pre, at).orElse {
        if knownAggregate(function) then SqlConvert.unsupported(function) else None
      }
    case analytic: AnalyticExpression if SqlQuantile.nameOf(analytic).isDefined =>
      quantileOrdinal(analytic, pre, at)
    case column: Column => columnAggregate(column, pre, post, at)
    case _ => None

  private def quantileOrdinal(
      expr: Expression,
      pre: SqlConvert.Frame,
      at: AggAt,
  ): Option[Int] =
    SqlQuantile.of(expr).flatMap { call =>
      SqlConvert
        .plainColumn(call.value, pre)
        .flatMap(source =>
          at.quantiles.get((source, call.probability, call.discrete, call.descending)),
        )
    }

  private def functionOrdinal(
      function: Function,
      pre: SqlConvert.Frame,
      at: AggAt,
  ): Option[Int] =
    val name = function.getName
    if name == null || function.isUnique then None
    else if function.isDistinct then
      if name.equalsIgnoreCase("count") then
        SqlConvert.arguments(function) match
          case List(arg) => SqlConvert.plainColumn(arg, pre).flatMap(at.distinct.get)
          case _ => None
      else None
    else if name.equalsIgnoreCase("count") && SqlConvert.countStar(function) then Some(at.countAt)
    else if name.equalsIgnoreCase("count") then mapped(function, pre, at.present)
    else if name.equalsIgnoreCase("sum") then
      mapped(function, pre, at.sum).orElse(matchedArg(function, at))
    else if name.equalsIgnoreCase("min") then mapped(function, pre, at.min)
    else if name.equalsIgnoreCase("max") then mapped(function, pre, at.max)
    else if SqlConvert.pickName(name).isDefined then
      val how = SqlConvert.pickKind(name).getOrElse(refused())
      SqlConvert.arguments(function) match
        case List(arg) =>
          SqlConvert.plainColumn(arg, pre).flatMap(source => at.pick.get((source, how)))
        case _ => None
    else if SqlConvert.spreadOf(name).isDefined then
      val (sample, root) = SqlConvert.spreadOf(name).getOrElse((true, true))
      SqlConvert.arguments(function) match
        case List(arg) =>
          SqlConvert.plainColumn(arg, pre).flatMap(source => at.spread.get((source, sample, root)))
        case _ => None
    else if Set("string_agg", "listagg").contains(name.toLowerCase(java.util.Locale.ROOT)) then
      val spec = SqlConvert.stringAggSpec(function)
      for
        source <- SqlConvert.plainColumn(spec.value, pre)
        orders <- orderOrdinals(spec.orders, pre)
        ordinal <- at.stringAgg.get((source, spec.separator, orders))
      yield ordinal
    else if SqlQuantile.nameOf(function).isDefined then quantileOrdinal(function, pre, at)
    else None

  private def orderOrdinals(
      orders: Vector[(Expression, Boolean, Boolean)],
      pre: SqlConvert.Frame,
  ): Option[Vector[(Int, Boolean, Boolean)]] =
    orders.foldLeft(Option(Vector.empty[(Int, Boolean, Boolean)])) {
      case (acc, (expr, descending, nullsFirst)) =>
        for
          done <- acc
          ordinal <- SqlConvert.plainColumn(expr, pre)
        yield done :+ (ordinal, descending, nullsFirst)
    }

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
      name.equalsIgnoreCase("avg") || SqlConvert.spreadOf(name).isDefined ||
      SqlConvert.pickName(name).isDefined || name.equalsIgnoreCase("string_agg") ||
      name.equalsIgnoreCase("listagg") || SqlQuantile.nameOf(function).isDefined)

  /** A qualified column is the key it names, not another key or alias with the same name. */
  private def columnAggregate(
      column: Column,
      pre: SqlConvert.Frame,
      post: SqlConvert.Frame,
      at: AggAt,
  ): Option[Int] =
    val name = SqlNames.column(column)
    val source = SqlFrom.qualified(pre, column)
    if name == null then None
    else if SqlFrom.isQualified(column) then source.flatMap(at.places.get)
    else
      at.keys
        .collectFirst { case (label, ordinal) if label.equalsIgnoreCase(name) => ordinal }
        .orElse(aggregateColumn(name, post, at))
        // The select may give the key another name.
        .orElse(SqlFrom.owned(pre, column).flatMap(at.places.get))
        .orElse(aliasAggregate(name, pre, post, at))

  /**
   * `having t > 50` where `t` is `sum(amt)`. The alias is resolved on a copy that does not look up
   * aliases again, so `select t as t` cannot recurse. The parsed select is not written.
   */
  private def aliasAggregate(
      name: String,
      pre: SqlConvert.Frame,
      post: SqlConvert.Frame,
      at: AggAt,
  ): Option[Int] =
    at.select.flatMap { plain =>
      SqlGroupAlias.expression(name, plain, pre).flatMap { expr =>
        resolveAgg(expr, pre, post, at.copy(select = None))
      }
    }

  private def aggregateColumn(name: String, post: SqlConvert.Frame, at: AggAt): Option[Int] =
    val fields = SqlConvert.schema(post)
    val found = fields.indexWhere(field => field.name.equalsIgnoreCase(name))
    if found < 0 then None
    else if found == at.countAt || at.sum.values.exists(ordinal => ordinal == found) ||
      at.min.values.exists(ordinal => ordinal == found) ||
      at.max.values.exists(ordinal => ordinal == found) ||
      at.present.values.exists(ordinal => ordinal == found) ||
      at.pick.values.exists(ordinal => ordinal == found) ||
      at.spread.values.exists(ordinal => ordinal == found) ||
      at.stringAgg.values.exists(ordinal => ordinal == found) ||
      at.distinct.values.exists(ordinal => ordinal == found) ||
      at.quantiles.values.exists(ordinal => ordinal == found)
    then Some(found)
    else None

  private def kernelName(bound: Bound): String = bound.kind match
    case SqlConvert.Aggregate.Count => "count"
    case SqlConvert.Aggregate.Present(_) => "present"
    case SqlConvert.Aggregate.Of(name, _) => name
    case SqlConvert.Aggregate.Distinct(_) => "distinct"
    case SqlConvert.Aggregate.Avg(_) => "avg"
    case SqlConvert.Aggregate.Pick(name, _, _) => name
    case SqlConvert.Aggregate.Spread(_, sample, root) =>
      SqlConvert.spreadLabel(sample, root)
    case SqlConvert.Aggregate.StringAgg(_, _, _) => "string_agg"
    case SqlConvert.Aggregate.Quantile(name, _, _, _, _) => name

  private def named(name: String)(bound: Bound): Boolean = bound.kind match
    case SqlConvert.Aggregate.Of(found, _) => found == name
    case SqlConvert.Aggregate.Count | SqlConvert.Aggregate.Present(_) |
        SqlConvert.Aggregate.Distinct(_) | SqlConvert.Aggregate.Avg(_) |
        SqlConvert.Aggregate.Spread(_, _, _) | SqlConvert.Aggregate.Pick(_, _, _) | SqlConvert.Aggregate.StringAgg(_, _, _) | SqlConvert.Aggregate.Quantile(_, _, _, _, _) =>
      false

  private def isAvg(bound: Bound): Boolean = bound.kind match
    case SqlConvert.Aggregate.Avg(_) => true
    case SqlConvert.Aggregate.Count | SqlConvert.Aggregate.Present(_) |
        SqlConvert.Aggregate.Of(_, _) | SqlConvert.Aggregate.Distinct(_) |
        SqlConvert.Aggregate.Spread(_, _, _) | SqlConvert.Aggregate.Pick(_, _, _) | SqlConvert.Aggregate.StringAgg(_, _, _) | SqlConvert.Aggregate.Quantile(_, _, _, _, _) =>
      false

  private def isSpread(bound: Bound): Boolean = bound.kind match
    case SqlConvert.Aggregate.Spread(_, _, _) => true
    case _ => false

  private def isDistinct(bound: Bound): Boolean = bound.kind match
    case SqlConvert.Aggregate.Distinct(_) => true
    case SqlConvert.Aggregate.Count | SqlConvert.Aggregate.Present(_) |
        SqlConvert.Aggregate.Of(_, _) | SqlConvert.Aggregate.Avg(_) |
        SqlConvert.Aggregate.Spread(_, _, _) | SqlConvert.Aggregate.Pick(_, _, _) |
        SqlConvert.Aggregate.StringAgg(_, _, _) | SqlConvert.Aggregate.Quantile(_, _, _, _, _) =>
      false

  private[sql] def refused(): Nothing =
    throw ScarletFailure.user(
      "a grouped select lists the keys, then count, sum, min, max, and count(distinct)",
    )

  private[sql] final case class Asked(kind: SqlConvert.Aggregate, alias: Option[String])

  private[sql] final case class Bound(
      kind: SqlConvert.Aggregate,
      alias: Option[String],
      source: Option[Int],
      integral: Option[Integral] = None,
      filter: Option[Int] = None,
      orders: Vector[(Int, Boolean, Boolean)] = Vector.empty,
  )

  /** How an average adds an integer input: as it is, or as the two halves of a long. */
  private[sql] enum Integral:
    case Narrow, Split

  private[sql] final case class AggAt(
      countAt: Int,
      sum: Map[Int, Int],
      min: Map[Int, Int],
      max: Map[Int, Int],
      present: Map[Int, Int],
      distinct: Map[Int, Int] = Map.empty,
      sumArgs: List[(Expression, Int)] = Nil,
      keys: List[(String, Int)] = Nil,
      places: Map[Int, Int] = Map.empty,
      spread: Map[(Int, Boolean, Boolean), Int] = Map.empty,
      pick: Map[(Int, PickKind), Int] = Map.empty,
      stringAgg: Map[(Int, Option[String], Vector[(Int, Boolean, Boolean)]), Int] = Map.empty,
      quantiles: Map[(Int, Double, Boolean, Boolean), Int] = Map.empty,
      select: Option[PlainSelect] = None,
  )

  private[sql] enum Piece:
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
