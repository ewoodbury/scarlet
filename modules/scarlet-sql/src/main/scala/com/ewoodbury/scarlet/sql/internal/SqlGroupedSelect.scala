package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.arithmetic.{
  Addition,
  Division,
  Modulo,
  Multiplication,
  Subtraction,
}
import net.sf.jsqlparser.expression.operators.conditional.{AndExpression, OrExpression}
import net.sf.jsqlparser.expression.operators.relational.{Between, IsNullExpression}
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.*

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.sql.internal.SqlConvert.{Frame, Prepared}

/**
 * Grouped select lists the strict shape in [[SqlGroup]] refuses: a group key left out of the
 * select list, a text or numeric literal in it, and arithmetic over aggregates and keys. The
 * measures the expressions read are bound on the input frame, the input is grouped once, and every
 * select item and the `HAVING` clause is then lowered on the grouped frame, where a key reads its
 * grouped column and an aggregate reads its measure. `sum(x) / count(*)` divides as a float, as a
 * ratio of two sums does. An `avg` sums its argument as a float and divides by the present count.
 * A literal beside an aggregate folds through the same arithmetic. Anything outside this shape
 * returns `None`, and [[SqlGroup]] keeps its own handling and refusals.
 */
private[sql] object SqlGroupedSelect:

  def prepare(
      plain: PlainSelect,
      keyOrdinals: List[Int],
      keyExprs: List[Expression],
      frame: Frame,
      omitted: Set[Int] = Set.empty,
  ): Option[Prepared] =
    if omitted.nonEmpty || keyOrdinals.isEmpty || !needed(plain, keyOrdinals, keyExprs, frame)
    then None
    else build(plain, keyOrdinals, frame)

  /**
   * A select item the strict shape refuses, a key the select list drops, or a `HAVING` that
   * computes over an aggregate.
   */
  private def needed(
      plain: PlainSelect,
      keyOrdinals: List[Int],
      keyExprs: List[Expression],
      frame: Frame,
  ): Boolean =
    val items = SqlConvert.itemsOf(plain)
    val allKeys = keyOrdinals.zip(keyExprs).forall { case (ordinal, keyExpr) =>
      items.exists(item =>
        SqlConvert.aggregate(item).isEmpty &&
          SqlConvert.selectsKey(SqlConvert.expressionOf(item), ordinal, keyExpr, frame),
      )
    }
    val loose = items.exists { item =>
      val expr = SqlConvert.expressionOf(item)
      SqlConvert.aggregate(item).isEmpty &&
      !selectsAnyKey(expr, keyOrdinals.zip(keyExprs), frame) &&
      !sumRatio(expr) &&
      SqlFormula.read(expr).isEmpty
    }
    val havingLoose = Option(plain.getHaving).exists(havingArith)
    loose || !allKeys || havingLoose

  private def selectsAnyKey(
      expr: Expression,
      pairs: List[(Int, Expression)],
      frame: Frame,
  ): Boolean = pairs.exists { case (ordinal, keyExpr) =>
    SqlConvert.selectsKey(expr, ordinal, keyExpr, frame)
  }

  /** `sum(left) / sum(right)`, the ratio the strict shape already runs. */
  private def sumRatio(expr: Expression): Boolean = SqlConvert.unwrap(expr) match
    case div: Division => sumCall(div.getLeftExpression) && sumCall(div.getRightExpression)
    case _ => false

  private def sumCall(expr: Expression): Boolean = SqlConvert.unwrap(expr) match
    case function: Function =>
      Option(function.getName).exists(_.equalsIgnoreCase("sum")) && !function.isDistinct &&
      !function.isUnique && SqlConvert.arguments(function).sizeIs == 1
    case _ => false

  /**
   * Arithmetic anywhere in `HAVING`, where the strict shape reads one aggregate against a literal.
   */
  private def havingArith(expr: Expression): Boolean = SqlConvert.unwrap(expr) match
    case binary: BinaryExpression =>
      isArithmetic(binary) || havingArith(binary.getLeftExpression) ||
      havingArith(binary.getRightExpression)
    case between: Between =>
      havingArith(between.getLeftExpression) || havingArith(between.getBetweenExpressionStart) ||
      havingArith(between.getBetweenExpressionEnd)
    case not: NotExpression => havingArith(not.getExpression)
    case signed: SignedExpression => havingArith(signed.getExpression)
    case _ => false

  private def isArithmetic(expr: BinaryExpression): Boolean = expr match
    case _: Addition | _: Subtraction | _: Multiplication | _: Division | _: Modulo => true
    case _ => false

  private def build(
      plain: PlainSelect,
      keyOrdinals: List[Int],
      frame: Frame,
  ): Option[Prepared] =
    val items = SqlConvert.itemsOf(plain)
    val calls = collect(items.map(SqlConvert.expressionOf)) ++
      Option(plain.getHaving).fold(Nil)(expr => collect(List(expr)))
    val collected = calls.flatMap(collectCall)
    for
      bound <- bindAll(collected, frame)
      grouped <- group(bound, keyOrdinals)
      aligned <- align(grouped, keyOrdinals.size, bound.measures)
      entries = bound.entries
      countAt = keyOrdinals.size
      keys = keyMap(keyOrdinals)
      having <- applyHaving(plain, grouped, entries, aligned, countAt, keys, frame)
      projected <- project(items, having, entries, aligned, countAt, keys, frame)
    yield Prepared.Rows(
      projected._1.rows,
      SqlConvert.uniqueNames(projected._2),
      SqlConvert.Origin.Grouped(frame),
    )

  /** Every aggregate call in the expressions, in first-seen order. */
  private def collect(exprs: List[Expression]): List[Expression] = exprs.flatMap(collectOne)

  private def collectOne(expr: Expression): List[Expression] = SqlConvert.unwrap(expr) match
    case function: Function =>
      if aggregateCall(function).isDefined then List(function) else Nil
    case binary: BinaryExpression =>
      collectOne(binary.getLeftExpression) ++ collectOne(binary.getRightExpression)
    case between: Between =>
      collectOne(between.getLeftExpression) ++
        collectOne(between.getBetweenExpressionStart) ++
        collectOne(between.getBetweenExpressionEnd)
    case not: NotExpression => collectOne(not.getExpression)
    case signed: SignedExpression => collectOne(signed.getExpression)
    case _ => Nil

  private def collectCall(expr: Expression): Option[AggCall] = SqlConvert.unwrap(expr) match
    case function: Function => aggregateCall(function)
    case _ => None

  private final case class AggCall(name: String, distinct: Boolean, arg: Option[Expression])

  private def aggregateCall(function: Function): Option[AggCall] =
    if function.isUnique then None
    else
      val name = Option(function.getName).map(_.toLowerCase(java.util.Locale.ROOT))
      name.flatMap { lowered =>
        if lowered == "count" && SqlConvert.countStar(function) then
          Some(AggCall("count", false, None))
        else if function.isDistinct then
          if lowered == "count" then
            SqlConvert.arguments(function) match
              case List(only) => Some(AggCall("distinct", true, Some(only)))
              case _ => None
          else None
        else if Set("sum", "min", "max", "avg").contains(lowered) then
          SqlConvert.arguments(function) match
            case List(only) => Some(AggCall(lowered, false, Some(only)))
            case _ => None
        else if lowered == "count" then
          SqlConvert.arguments(function) match
            case List(only) => Some(AggCall("present", false, Some(only)))
            case _ => None
        else None
      }

  private def sameCall(left: AggCall, right: AggCall): Boolean =
    left.name == right.name && left.distinct == right.distinct &&
      ((left.arg, right.arg) match
        case (None, None) => true
        case (Some(a), Some(b)) => SqlFormula.same(a, b)
        case _ => false)

  private final case class Entry(call: AggCall, first: Int, second: Option[Int])

  private final case class Bound(
      frame: Frame,
      measures: Vector[Measure],
      entries: Vector[Entry],
  )

  private def bindAll(calls: List[AggCall], frame: Frame): Option[Bound] =
    val distinct = calls
      .foldLeft(List.empty[AggCall]) { (seen, call) =>
        if seen.exists(other => sameCall(other, call)) then seen else call :: seen
      }
      .reverse
    val (boundFrame, measuresRev, entriesRev) = distinct.foldLeft(
      (frame, Vector.empty[Measure], Vector.empty[Entry]),
    ) { case ((current, measures, entries), call) =>
      bindOne(call, current, measures, entries)
    }
    Some(Bound(boundFrame, measuresRev, entriesRev.reverse))

  private def bindOne(
      call: AggCall,
      frame: Frame,
      measures: Vector[Measure],
      entries: Vector[Entry],
  ): (Frame, Vector[Measure], Vector[Entry]) =
    call match
      case AggCall("count", _, None) => (frame, measures, entries :+ Entry(call, -1, None))
      case AggCall("avg", _, Some(arg)) =>
        val (placed, ordinal) = SqlExpr.side(arg, frame)
        val (floated, floatOrdinal) = placed.bind(ColumnExpr.Cast(ordinal, ColumnKind.Float64))
        (
          floated,
          measures :+ Measure.Sum(floatOrdinal) :+ Measure.Present(ordinal),
          entries :+ Entry(call, measures.size, Some(measures.size + 1)),
        )
      case AggCall("sum", _, Some(arg)) =>
        val (placed, ordinal) = SqlExpr.side(arg, frame)
        (placed, measures :+ Measure.Sum(ordinal), entries :+ Entry(call, measures.size, None))
      case AggCall("min", _, Some(arg)) =>
        val (placed, ordinal) = SqlExpr.side(arg, frame)
        (placed, measures :+ Measure.Min(ordinal), entries :+ Entry(call, measures.size, None))
      case AggCall("max", _, Some(arg)) =>
        val (placed, ordinal) = SqlExpr.side(arg, frame)
        (placed, measures :+ Measure.Max(ordinal), entries :+ Entry(call, measures.size, None))
      case AggCall("present", _, Some(arg)) =>
        val (placed, ordinal) = SqlExpr.side(arg, frame)
        (placed, measures :+ Measure.Present(ordinal), entries :+ Entry(call, measures.size, None))
      case AggCall("distinct", _, Some(arg)) =>
        val (placed, ordinal) = SqlExpr.side(arg, frame)
        (
          placed,
          measures :+ Measure.Distinct(ordinal),
          entries :+ Entry(call, measures.size, None),
        )
      case _ => (frame, measures, entries)

  private def group(bound: Bound, keyOrdinals: List[Int]): Option[Frame] =
    Some(
      bound.frame.copy(rows = SqlRel.group(bound.frame.rows, keyOrdinals.toVector, bound.measures)),
    )

  /** Pairs each emitted measure with its output ordinal, by the stem names the kernels emit. */
  private def align(
      frame: Frame,
      keyCount: Int,
      measures: Vector[Measure],
  ): Option[List[(Measure, Int)]] =
    val fields = SqlConvert.schema(frame)
    if fields.lift(keyCount).exists(_.name == "count") then
      val tail = fields.drop(keyCount + 1)
      val (pairedRev, _) = measures.zipWithIndex.foldLeft((List.empty[(Measure, Int)], 0)) {
        case ((acc, cursor), (measure, index)) =>
          val expected = measureName(measures, measure, index)
          if tail.lift(cursor).exists(_.name == expected) then
            ((measure, keyCount + 1 + cursor) :: acc, cursor + 1)
          else if isSum(measure) then (acc, cursor)
          else throw ScarletFailure.user(s"a group did not emit $expected")
      }
      Some(pairedRev.reverse)
    else None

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

  private def keyMap(keyOrdinals: List[Int]): List[(Int, Int)] =
    keyOrdinals.zipWithIndex.map((ordinal, at) => ordinal -> at)

  private def entryFor(call: AggCall, entries: Vector[Entry]): Option[Entry] =
    entries.find(entry => sameCall(entry.call, call))

  private def alignedOrdinal(
      index: Int,
      aligned: List[(Measure, Int)],
  ): Option[Int] = aligned.lift(index).map(_._2)

  private def applyHaving(
      plain: PlainSelect,
      frame: Frame,
      entries: Vector[Entry],
      aligned: List[(Measure, Int)],
      countAt: Int,
      keys: List[(Int, Int)],
      input: Frame,
  ): Option[Frame] =
    Option(plain.getHaving).fold(Some(frame)) { having =>
      translate(having, frame, entries, aligned, countAt, keys, input).map { (built, ordinal) =>
        built.filter(ordinal, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)))
      }
    }

  private def project(
      items: List[SelectItem[?]],
      frame: Frame,
      entries: Vector[Entry],
      aligned: List[(Measure, Int)],
      countAt: Int,
      keys: List[(Int, Int)],
      input: Frame,
  ): Option[(Frame, Vector[(Int, String)])] =
    val start: Option[(Frame, Vector[(Int, String)])] = Some((frame, Vector.empty[(Int, String)]))
    items.foldLeft(start) {
      case (Some((current, spec)), item) =>
        translate(SqlConvert.expressionOf(item), current, entries, aligned, countAt, keys, input)
          .map { (built, ordinal) =>
            val label = aliasOf(item).getOrElse(
              SqlConvert.schema(built).lift(ordinal).map(_.name).getOrElse(String.valueOf(item)),
            )
            (built, spec :+ (ordinal, label))
          }
      case (None, _) => None
    }

  private def aliasOf(item: SelectItem[?]): Option[String] =
    val alias = item.getAlias
    if alias != null && alias.getName != null && alias.getName.nonEmpty then Some(alias.getName)
    else None

  private def translate(
      expr: Expression,
      frame: Frame,
      entries: Vector[Entry],
      aligned: List[(Measure, Int)],
      countAt: Int,
      keys: List[(Int, Int)],
      input: Frame,
  ): Option[(Frame, Int)] = SqlConvert.unwrap(expr) match
    case function: Function => aggregateOrdinal(function, frame, entries, aligned, countAt)
    case column: Column => keyOrdinal(column, frame, keys, input)
    case value: StringValue =>
      literalText(value, frame)
    case _: LongValue | _: DoubleValue | _: SignedExpression =>
      try Some(SqlExpr.side(expr, frame))
      catch case _: IllegalArgumentException => None
    case add: Addition =>
      binary(add, frame, ColumnExpr.Add.apply, entries, aligned, countAt, keys, input)
    case sub: Subtraction =>
      binary(sub, frame, ColumnExpr.Sub.apply, entries, aligned, countAt, keys, input)
    case mul: Multiplication =>
      binary(mul, frame, ColumnExpr.Mul.apply, entries, aligned, countAt, keys, input)
    case div: Division => divide(div, frame, entries, aligned, countAt, keys, input)
    case modulo: Modulo => remainder(modulo, frame, entries, aligned, countAt, keys, input)
    case and: AndExpression =>
      binary(and, frame, ColumnExpr.And.apply, entries, aligned, countAt, keys, input)
    case or: OrExpression =>
      binary(or, frame, ColumnExpr.Or.apply, entries, aligned, countAt, keys, input)
    case not: NotExpression =>
      translate(not.getExpression, frame, entries, aligned, countAt, keys, input).map {
        (built, ordinal) => built.bind(ColumnExpr.Not(ordinal))
      }
    case isNull: IsNullExpression =>
      translate(isNull.getLeftExpression, frame, entries, aligned, countAt, keys, input).flatMap {
        (built, ordinal) =>
          val (flagged, flag) = built.bind(ColumnExpr.IsNull(ordinal))
          Some(
            if SqlPred.notNull(isNull) then flagged.bind(ColumnExpr.Not(flag)) else (flagged, flag),
          )
      }
    case between: Between => betweenBool(between, frame, entries, aligned, countAt, keys, input)
    case _ =>
      SqlPred.comparison(expr).flatMap { (op, left, right) =>
        for
          (leftFrame, leftAt) <- translate(left, frame, entries, aligned, countAt, keys, input)
          (rightFrame, rightAt) <- translate(
            right,
            leftFrame,
            entries,
            aligned,
            countAt,
            keys,
            input,
          )
        yield rightFrame.bind(ColumnExpr.Compare(op, leftAt, rightAt))
      }

  private def aggregateOrdinal(
      function: Function,
      frame: Frame,
      entries: Vector[Entry],
      aligned: List[(Measure, Int)],
      countAt: Int,
  ): Option[(Frame, Int)] =
    aggregateCall(function).flatMap { call =>
      entryFor(call, entries).flatMap {
        case Entry(_, -1, _) => Some((frame, countAt))
        case Entry(_, first, None) =>
          alignedOrdinal(first, aligned).map(ordinal => (frame, ordinal))
        case Entry(_, first, Some(second)) =>
          for
            sumAt <- alignedOrdinal(first, aligned)
            presentAt <- alignedOrdinal(second, aligned)
          yield floatDiv(frame, sumAt, presentAt)
      }
    }

  private def floatDiv(frame: Frame, left: Int, right: Int): (Frame, Int) =
    val (castLeft, leftOrdinal) = frame.bind(ColumnExpr.Cast(left, ColumnKind.Float64))
    val (castRight, rightOrdinal) = castLeft.bind(ColumnExpr.Cast(right, ColumnKind.Float64))
    castRight.bind(ColumnExpr.Div(leftOrdinal, rightOrdinal))

  private def keyOrdinal(
      column: Column,
      frame: Frame,
      keys: List[(Int, Int)],
      input: Frame,
  ): Option[(Frame, Int)] =
    SqlConvert.plainColumn(column, input).flatMap { source =>
      keys.collectFirst { case (ordinal, at) if ordinal == source => (frame, at) }
    }

  private def literalText(value: StringValue, frame: Frame): Option[(Frame, Int)] =
    SqlDate.bindLiteral(value, frame).orElse {
      if value.getValue == null then None
      else Some(frame.bind(ColumnExpr.Lit(ColumnLiteral.Utf8(value.getValue))))
    }

  private def binary(
      expr: BinaryExpression,
      frame: Frame,
      make: (Int, Int) => ColumnExpr,
      entries: Vector[Entry],
      aligned: List[(Measure, Int)],
      countAt: Int,
      keys: List[(Int, Int)],
      input: Frame,
  ): Option[(Frame, Int)] =
    for
      (leftFrame, leftAt) <- translate(
        expr.getLeftExpression,
        frame,
        entries,
        aligned,
        countAt,
        keys,
        input,
      )
      (rightFrame, rightAt) <- translate(
        expr.getRightExpression,
        leftFrame,
        entries,
        aligned,
        countAt,
        keys,
        input,
      )
    yield rightFrame.bind(make(leftAt, rightAt))

  private def divide(
      expr: Division,
      frame: Frame,
      entries: Vector[Entry],
      aligned: List[(Measure, Int)],
      countAt: Int,
      keys: List[(Int, Int)],
      input: Frame,
  ): Option[(Frame, Int)] =
    for
      (leftFrame, leftAt) <- translate(
        expr.getLeftExpression,
        frame,
        entries,
        aligned,
        countAt,
        keys,
        input,
      )
      (rightFrame, rightAt) <- translate(
        expr.getRightExpression,
        leftFrame,
        entries,
        aligned,
        countAt,
        keys,
        input,
      )
    yield
      if whole(SqlConvert.kindAt(rightFrame, leftAt)) && whole(
          SqlConvert.kindAt(rightFrame, rightAt),
        )
      then floatDiv(rightFrame, leftAt, rightAt)
      else rightFrame.bind(ColumnExpr.Div(leftAt, rightAt))

  private def whole(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 => true
    case _ => false

  private def remainder(
      expr: Modulo,
      frame: Frame,
      entries: Vector[Entry],
      aligned: List[(Measure, Int)],
      countAt: Int,
      keys: List[(Int, Int)],
      input: Frame,
  ): Option[(Frame, Int)] =
    for
      (leftFrame, leftAt) <- translate(
        expr.getLeftExpression,
        frame,
        entries,
        aligned,
        countAt,
        keys,
        input,
      )
      (rightFrame, rightAt) <- translate(
        expr.getRightExpression,
        leftFrame,
        entries,
        aligned,
        countAt,
        keys,
        input,
      )
      if whole(SqlConvert.kindAt(rightFrame, leftAt)) && whole(
        SqlConvert.kindAt(rightFrame, rightAt),
      )
    yield
      val (quoted, quot) = rightFrame.bind(ColumnExpr.Div(leftAt, rightAt))
      val (product, prod) = quoted.bind(ColumnExpr.Mul(quot, rightAt))
      product.bind(ColumnExpr.Sub(leftAt, prod))

  private def betweenBool(
      between: Between,
      frame: Frame,
      entries: Vector[Entry],
      aligned: List[(Measure, Int)],
      countAt: Int,
      keys: List[(Int, Int)],
      input: Frame,
  ): Option[(Frame, Int)] =
    for
      (lowFrame, lowAt) <- translate(
        between.getBetweenExpressionStart,
        frame,
        entries,
        aligned,
        countAt,
        keys,
        input,
      )
      (highFrame, highAt) <- translate(
        between.getBetweenExpressionEnd,
        lowFrame,
        entries,
        aligned,
        countAt,
        keys,
        input,
      )
      (valueFrame, valueAt) <- translate(
        between.getLeftExpression,
        highFrame,
        entries,
        aligned,
        countAt,
        keys,
        input,
      )
      (geFrame, ge) <- Some(valueFrame.bind(ColumnExpr.Compare(CompareOp.Ge, valueAt, lowAt)))
      (leFrame, le) <- Some(geFrame.bind(ColumnExpr.Compare(CompareOp.Le, valueAt, highAt)))
    yield
      val (combined, flag) = leFrame.bind(ColumnExpr.And(ge, le))
      if between.isNot then combined.bind(ColumnExpr.Not(flag)) else (combined, flag)
