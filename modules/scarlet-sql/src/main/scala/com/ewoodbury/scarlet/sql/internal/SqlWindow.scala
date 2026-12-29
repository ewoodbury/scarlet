package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.relational.ExpressionList
import net.sf.jsqlparser.statement.select.{AllColumns, OrderByElement}

import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Ranking and running-aggregate windows in a select list.
 *
 * `row_number`, `rank`, and `dense_rank` over `PARTITION BY` / `ORDER BY` append one Int64 column.
 * `ntile(n)` splits each partition into `n` buckets as evenly as possible, numbered 1-based, and
 * needs a literal positive `n`. `rank` and `dense_rank` need an `ORDER BY`. `percent_rank` and
 * `cume_dist` append one Float64 column, need no `ORDER BY`, and use the rank peer logic. `sum`,
 * `count`, `avg`, `min`, and `max` use the whole partition when there is no ORDER BY, otherwise
 * RANGE unbounded preceding to the current row, with peers included. An explicit ROWS frame may
 * name unbounded, current row, or a literal N preceding or following. `lag` and `lead` take an
 * optional literal offset, default 1, and an optional literal default. `first_value` and
 * `last_value` honor the frame. `nth_value` takes a literal positive `n` and honors the frame,
 * null when the frame has fewer than `n` rows. `IGNORE NULLS` on lag, lead, first_value,
 * last_value, and nth_value skips null source rows; the default is RESPECT NULLS. A named window
 * expands `OVER w` from `WINDOW w AS (...)`. A RANGE literal offset is a value distance on a
 * single numeric ORDER BY key, peers included. A multi-key or non-numeric RANGE offset, a frame on
 * a ranking function or on lag or lead, a non-literal offset, a window that refers to another
 * named window or adds clauses to a name, `DISTINCT`, `FILTER`, `IGNORE NULLS` on another
 * function, or any other function names the node.
 */
private[sql] object SqlWindow:

  def orSide(
      expr: Expression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    SqlConvert.unwrap(expr) match
      case analytic: AnalyticExpression => bind(analytic, frame)
      case _ => SqlExpr.side(expr, frame)

  def windowsOf(
      plain: net.sf.jsqlparser.statement.select.PlainSelect,
  ): Map[String, WindowDefinition] =
    val list = plain.getWindowDefinitions
    if list == null || list.isEmpty then Map.empty
    else
      list.asScala.foldLeft(Map.empty[String, WindowDefinition]) { (acc, definition) =>
        val raw = definition.getWindowName
        if raw == null || raw.isEmpty then SqlConvert.unsupported(definition)
        val name = raw.toLowerCase(Locale.ROOT)
        if acc.contains(name) then SqlConvert.unsupported(definition)
        acc + (name -> definition)
      }

  def bind(
      analytic: AnalyticExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    refuseExtras(analytic)
    val (withArg, raw) = functionOf(analytic, frame)
    val fn = withIgnoreNulls(analytic, raw)
    refuseOffsetDefault(analytic, fn)
    val named = namedWindow(analytic, withArg)
    val (partitioned, partitions) = partitionOrdinals(analytic, withArg, named)
    val (ordered, keys) = orderKeys(analytic, partitioned, named)
    if (fn == WindowFn.Rank || fn == WindowFn.DenseRank) && keys.isEmpty then
      SqlConvert.unsupported(analytic)
    val windowFrame = frameOf(analytic, keys, fn, named)
    refuseRangeOffset(analytic, windowFrame, keys, SqlConvert.schema(ordered))
    val call = WindowCall(fn, s"${fn.defaultName}_${ordered.next}")
    val rows = ordered.rows.windowColumns(partitions, keys, Vector(call), windowFrame)
    val next = ordered.copy(rows = rows, next = ordered.next + 1)
    val ordinal = WideFields
      .known(rows.plan)
      .map(_.size - 1)
      .getOrElse(throw ScarletFailure.user("a window did not append"))
    (next, ordinal)

  private def functionOf(
      analytic: AnalyticExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, WindowFn) =
    val name = analytic.getName
    if name == null then SqlConvert.unsupported(analytic)
    else if name.equalsIgnoreCase("row_number") then
      refuseArgument(analytic)
      (frame, WindowFn.RowNumber)
    else if name.equalsIgnoreCase("rank") then
      refuseArgument(analytic)
      (frame, WindowFn.Rank)
    else if name.equalsIgnoreCase("dense_rank") then
      refuseArgument(analytic)
      (frame, WindowFn.DenseRank)
    else if name.equalsIgnoreCase("percent_rank") then
      refuseArgument(analytic)
      (frame, WindowFn.PercentRank)
    else if name.equalsIgnoreCase("cume_dist") then
      refuseArgument(analytic)
      (frame, WindowFn.CumeDist)
    else if name.equalsIgnoreCase("count") then countOf(analytic, frame)
    else if name.equalsIgnoreCase("sum") then aggregateOf(analytic, frame, sum = true)
    else if name.equalsIgnoreCase("avg") then aggregateOf(analytic, frame, sum = false)
    else if name.equalsIgnoreCase("min") then extremumOf(analytic, frame, minimum = true)
    else if name.equalsIgnoreCase("max") then extremumOf(analytic, frame, minimum = false)
    else if name.equalsIgnoreCase("lag") then shiftOf(analytic, frame, lag = true)
    else if name.equalsIgnoreCase("lead") then shiftOf(analytic, frame, lag = false)
    else if name.equalsIgnoreCase("first_value") then edgeOf(analytic, frame, first = true)
    else if name.equalsIgnoreCase("last_value") then edgeOf(analytic, frame, first = false)
    else if name.equalsIgnoreCase("ntile") then ntileOf(analytic, frame)
    else if name.equalsIgnoreCase("nth_value") then nthOf(analytic, frame)
    else SqlConvert.unsupported(analytic)

  private def ntileOf(
      analytic: AnalyticExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, WindowFn) =
    if analytic.isAllColumns || analytic.getExpression == null then
      SqlConvert.unsupported(analytic)
    val buckets = literalLong(analytic.getExpression, analytic)
    if buckets <= 0 then SqlConvert.unsupported(analytic)
    (frame, WindowFn.Ntile(buckets))

  private def countOf(
      analytic: AnalyticExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, WindowFn) =
    if countStar(analytic) then (frame, WindowFn.CountStar)
    else
      val (next, ordinal) = SqlExpr.side(analytic.getExpression, frame)
      (next, WindowFn.Count(ordinal))

  private def countStar(analytic: AnalyticExpression): Boolean =
    analytic.isAllColumns || analytic.getExpression == null ||
      (SqlConvert.unwrap(analytic.getExpression) match
        case _: AllColumns => true
        case _ => false)

  private def aggregateOf(
      analytic: AnalyticExpression,
      frame: SqlConvert.Frame,
      sum: Boolean,
  ): (SqlConvert.Frame, WindowFn) =
    if analytic.isAllColumns || analytic.getExpression == null then
      SqlConvert.unsupported(analytic)
    val (next, ordinal) = SqlExpr.side(analytic.getExpression, frame)
    val fn = if sum then WindowFn.Sum(ordinal) else WindowFn.Avg(ordinal)
    val _ = WindowFn.outputKind(fn, SqlConvert.schema(next))
    (next, fn)

  private def extremumOf(
      analytic: AnalyticExpression,
      frame: SqlConvert.Frame,
      minimum: Boolean,
  ): (SqlConvert.Frame, WindowFn) =
    if analytic.isAllColumns || analytic.getExpression == null then
      SqlConvert.unsupported(analytic)
    val (next, ordinal) = SqlExpr.side(analytic.getExpression, frame)
    val fn = if minimum then WindowFn.Min(ordinal) else WindowFn.Max(ordinal)
    val _ = WindowFn.outputKind(fn, SqlConvert.schema(next))
    (next, fn)

  private def refuseArgument(analytic: AnalyticExpression): Unit =
    if analytic.getExpression != null || analytic.isAllColumns then
      SqlConvert.unsupported(analytic)

  private def refuseExtras(analytic: AnalyticExpression): Unit =
    if analytic.getType != AnalyticType.OVER then SqlConvert.unsupported(analytic)
    if analytic.isDistinct || analytic.isUnique then SqlConvert.unsupported(analytic)
    if analytic.getFilterExpression != null then SqlConvert.unsupported(analytic)
    if analytic.getKeep != null then SqlConvert.unsupported(analytic)
    if analytic.getHavingClause != null then SqlConvert.unsupported(analytic)
    if analytic.getLimit != null then SqlConvert.unsupported(analytic)

  private def namedWindow(
      analytic: AnalyticExpression,
      frame: SqlConvert.Frame,
  ): Option[WindowDefinition] =
    val raw = analytic.getWindowName
    if raw == null then None
    else
      if inlineWindow(analytic) then SqlConvert.unsupported(analytic)
      frame.windows.get(raw.toLowerCase(Locale.ROOT)) match
        case Some(definition) => Some(definition)
        case None => SqlConvert.unsupported(analytic)

  private def inlineWindow(analytic: AnalyticExpression): Boolean =
    analytic.getPartitionExpressionList != null || analytic.getOrderByElements != null ||
      analytic.getWindowElement != null

  private def partitionOrdinals(
      analytic: AnalyticExpression,
      frame: SqlConvert.Frame,
      named: Option[WindowDefinition],
  ): (SqlConvert.Frame, Vector[Int]) =
    partitionsOf(analytic, named) match
      case None => (frame, Vector.empty[Int])
      case Some(list) =>
        list.asScala.toVector.foldLeft((frame, Vector.empty[Int])) {
          case ((current, ordinals), expr) =>
            val (next, ordinal) = SqlExpr.side(expr, current)
            (next, ordinals :+ ordinal)
        }

  private def orderKeys(
      analytic: AnalyticExpression,
      frame: SqlConvert.Frame,
      named: Option[WindowDefinition],
  ): (SqlConvert.Frame, Vector[SortKey]) =
    ordersOf(analytic, named) match
      case None => (frame, Vector.empty[SortKey])
      case Some(elements) =>
        elements.asScala.toVector.foldLeft((frame, Vector.empty[SortKey])) {
          case ((current, keys), element) =>
            // Nulls already sort last for ascending and descending keys, so NULLS LAST asks for
            // the order Scarlet already produces. NULLS FIRST stays refused.
            if Option(element.getNullOrdering).contains(OrderByElement.NullOrdering.NULLS_FIRST) ||
              element.isMysqlWithRollup
            then SqlConvert.unsupported(element)
            val expr = element.getExpression
            if expr == null then SqlConvert.unsupported(element)
            val (next, ordinal) = SqlExpr.side(expr, current)
            (next, keys :+ SortKey(ordinal, descending = !element.isAsc))
        }

  private def partitionsOf(
      analytic: AnalyticExpression,
      named: Option[WindowDefinition],
  ): Option[ExpressionList[?]] =
    Option(analytic.getPartitionExpressionList).orElse(
      named
        .orElse(Option(analytic.getWindowDefinition))
        .flatMap(d => Option(d.getPartitionExpressionList)),
    )

  private def ordersOf(
      analytic: AnalyticExpression,
      named: Option[WindowDefinition],
  ): Option[java.util.List[OrderByElement]] =
    Option(analytic.getOrderByElements).orElse(
      named
        .orElse(Option(analytic.getWindowDefinition))
        .flatMap(d => Option(d.getOrderByElements)),
    )

  private def frameOf(
      analytic: AnalyticExpression,
      keys: Vector[SortKey],
      fn: WindowFn,
      named: Option[WindowDefinition],
  ): WindowFrame =
    val element =
      named.map(_.getWindowElement).getOrElse(analytic.getWindowElement)
    if element == null then WindowFrame.default(keys)
    else
      fn match
        case WindowFn.RowNumber | WindowFn.Rank | WindowFn.DenseRank | WindowFn.PercentRank |
            WindowFn.CumeDist | WindowFn.Ntile(_) | WindowFn.Lag(_, _, _, _) |
            WindowFn.Lead(_, _, _, _) =>
          SqlConvert.unsupported(analytic)
        case _ =>
          parseFrame(element, analytic)

  private def parseFrame(element: WindowElement, analytic: AnalyticExpression): WindowFrame =
    val units = Option(element.getType) match
      case Some(WindowElement.Type.ROWS) => WindowUnits.Rows
      case Some(WindowElement.Type.RANGE) => WindowUnits.Range
      case None => SqlConvert.unsupported(analytic)
    val (start, end) =
      if element.getRange != null then
        if element.getOffset != null then SqlConvert.unsupported(analytic)
        val range = element.getRange
        if range.getStart == null || range.getEnd == null then SqlConvert.unsupported(analytic)
        (boundOf(range.getStart, analytic), boundOf(range.getEnd, analytic))
      else if element.getOffset != null then
        (boundOf(element.getOffset, analytic), WindowBound.CurrentRow)
      else SqlConvert.unsupported(analytic)
    WindowFrame(units, start, end)

  private def refuseRangeOffset(
      analytic: AnalyticExpression,
      frame: WindowFrame,
      keys: Vector[SortKey],
      fields: Vector[ColumnField],
  ): Unit =
    if frame.units != WindowUnits.Range || !WindowFrame.hasLiteralOffset(frame) then ()
    else
      val key = keys match
        case Vector(only) => only
        case _ => SqlConvert.unsupported(analytic)
      val kind = fields
        .lift(key.ordinal)
        .map(_.kind)
        .getOrElse(SqlConvert.unsupported(analytic))
      kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 |
            ColumnKind.Decimal(_, _) =>
          ()
        case _ => SqlConvert.unsupported(analytic)

  private def boundOf(offset: WindowOffset, analytic: AnalyticExpression): WindowBound =

    offset.getType match
      case WindowOffset.Type.CURRENT =>
        if offset.getExpression != null then SqlConvert.unsupported(analytic)
        WindowBound.CurrentRow
      case WindowOffset.Type.PRECEDING =>
        offsetBound(offset.getExpression, preceding = true, analytic)
      case WindowOffset.Type.FOLLOWING =>
        offsetBound(offset.getExpression, preceding = false, analytic)
      case _ => SqlConvert.unsupported(analytic)

  private def offsetBound(
      expr: Expression,
      preceding: Boolean,
      analytic: AnalyticExpression,
  ): WindowBound =
    if expr == null then
      if preceding then WindowBound.UnboundedPreceding else WindowBound.UnboundedFollowing
    else
      val count = offsetCount(expr, analytic)
      if count == 0 then WindowBound.CurrentRow
      else if preceding then WindowBound.Preceding(count)
      else WindowBound.Following(count)

  private def offsetCount(expr: Expression, analytic: AnalyticExpression): Int =
    literalLong(expr, analytic)

  private def refuseOffsetDefault(analytic: AnalyticExpression, fn: WindowFn): Unit =
    fn match
      case WindowFn.Lag(_, _, _, _) | WindowFn.Lead(_, _, _, _) => ()
      case WindowFn.NthValue(_, _, _) =>
        if analytic.getDefaultValue != null then SqlConvert.unsupported(analytic)
      case _ =>
        if analytic.getOffset != null || analytic.getDefaultValue != null then
          SqlConvert.unsupported(analytic)

  private def withIgnoreNulls(analytic: AnalyticExpression, fn: WindowFn): WindowFn =
    if !analytic.isIgnoreNulls && !analytic.isIgnoreNullsOutside then fn
    else
      fn match
        case WindowFn.Lag(column, offset, default, _) =>
          WindowFn.Lag(column, offset, default, ignoreNulls = true)
        case WindowFn.Lead(column, offset, default, _) =>
          WindowFn.Lead(column, offset, default, ignoreNulls = true)
        case WindowFn.FirstValue(column, _) =>
          WindowFn.FirstValue(column, ignoreNulls = true)
        case WindowFn.LastValue(column, _) =>
          WindowFn.LastValue(column, ignoreNulls = true)
        case WindowFn.NthValue(column, nth, _) =>
          WindowFn.NthValue(column, nth, ignoreNulls = true)
        case _ => SqlConvert.unsupported(analytic)

  private def shiftOf(
      analytic: AnalyticExpression,
      frame: SqlConvert.Frame,
      lag: Boolean,
  ): (SqlConvert.Frame, WindowFn) =
    if analytic.isAllColumns || analytic.getExpression == null then
      SqlConvert.unsupported(analytic)
    val (next, ordinal) = SqlExpr.side(analytic.getExpression, frame)
    val signed = offsetOf(analytic.getOffset, analytic)
    val (lagging, offset) =
      if signed < 0 then (!lag, -signed) else (lag, signed)
    val default = defaultOf(analytic.getDefaultValue, SqlConvert.schema(next), ordinal, analytic)
    val fn =
      if lagging then WindowFn.Lag(ordinal, offset, default)
      else WindowFn.Lead(ordinal, offset, default)
    val _ = WindowFn.outputKind(fn, SqlConvert.schema(next))
    (next, fn)

  private def edgeOf(
      analytic: AnalyticExpression,
      frame: SqlConvert.Frame,
      first: Boolean,
  ): (SqlConvert.Frame, WindowFn) =
    if analytic.isAllColumns || analytic.getExpression == null then
      SqlConvert.unsupported(analytic)
    val (next, ordinal) = SqlExpr.side(analytic.getExpression, frame)
    val fn = if first then WindowFn.FirstValue(ordinal) else WindowFn.LastValue(ordinal)
    val _ = WindowFn.outputKind(fn, SqlConvert.schema(next))
    (next, fn)

  private def nthOf(
      analytic: AnalyticExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, WindowFn) =
    if analytic.isAllColumns || analytic.getExpression == null then
      SqlConvert.unsupported(analytic)
    val (next, ordinal) = SqlExpr.side(analytic.getExpression, frame)
    if analytic.getOffset == null then SqlConvert.unsupported(analytic)
    val nth = literalLong(analytic.getOffset, analytic)
    if nth <= 0 then SqlConvert.unsupported(analytic)
    val fn = WindowFn.NthValue(ordinal, nth)
    val _ = WindowFn.outputKind(fn, SqlConvert.schema(next))
    (next, fn)

  private def offsetOf(expr: Expression, analytic: AnalyticExpression): Int =
    if expr == null then 1
    else
      val value = SqlConvert.unwrap(expr) match
        case number: LongValue => number.getValue
        case signed: SignedExpression =>
          SqlConvert.unwrap(signed.getExpression) match
            case number: LongValue if signed.getSign == '-' => -number.getValue
            case number: LongValue if signed.getSign == '+' => number.getValue
            case _ => SqlConvert.unsupported(analytic)
        case _ => SqlConvert.unsupported(analytic)
      if value < -Int.MaxValue.toLong || value > Int.MaxValue.toLong then
        SqlConvert.unsupported(analytic)
      value.toInt

  private def literalLong(expr: Expression, analytic: AnalyticExpression): Int =
    val value = SqlConvert.unwrap(expr) match
      case number: LongValue => number.getValue
      case signed: SignedExpression =>
        SqlConvert.unwrap(signed.getExpression) match
          case number: LongValue if signed.getSign == '-' => -number.getValue
          case number: LongValue if signed.getSign == '+' => number.getValue
          case _ => SqlConvert.unsupported(analytic)
      case _ => SqlConvert.unsupported(analytic)
    if value < 0L || value > Int.MaxValue.toLong then SqlConvert.unsupported(analytic)
    value.toInt

  private def defaultOf(
      expr: Expression,
      fields: Vector[ColumnField],
      ordinal: Int,
      analytic: AnalyticExpression,
  ): Option[ColumnLiteral] =
    if expr == null then None
    else
      val kind = fields
        .lift(ordinal)
        .map(_.kind)
        .getOrElse(SqlConvert.unsupported(analytic))
      SqlConvert.unwrap(expr) match
        case _: NullValue => None
        case param: JdbcParameter if SqlParams.isNull(param) => None
        case other =>
          kind match
            case ColumnKind.Decimal(precision, scale) =>
              decimalDefault(other, precision, scale)
                .orElse(SqlConvert.unsupported(analytic))
            case ColumnKind.Bool =>
              convertedDefault(other, kind).orElse(SqlConvert.unsupported(analytic))
            case _ =>
              SqlExpr.typedLiteral(other, kind) match
                case Some(literal) => Some(literal)
                case None => convertedDefault(other, kind).orElse(SqlConvert.unsupported(analytic))

  /** A real or text default rescaled to a decimal kind, as DuckDB casts it. */
  private def decimalDefault(
      expr: Expression,
      precision: Int,
      scale: Int,
  ): Option[ColumnLiteral] =
    val parsed: Option[java.math.BigDecimal] =
      SqlConvert.unwrap(expr) match
        case value: LongValue => Some(java.math.BigDecimal.valueOf(value.getValue))
        case value: DoubleValue => Some(new java.math.BigDecimal(value.toString))
        case signed: SignedExpression if signed.getSign == '-' || signed.getSign == '+' =>
          SqlConvert.unwrap(signed.getExpression) match
            case number: LongValue =>
              Some(
                java.math.BigDecimal.valueOf(
                  if signed.getSign == '-' then -number.getValue else number.getValue,
                ),
              )
            case number: DoubleValue =>
              Some(
                new java.math.BigDecimal(number.toString)
                  .multiply(java.math.BigDecimal.valueOf(if signed.getSign == '-' then -1 else 1)),
              )
            case _ => None
        case value: StringValue =>
          try Some(new java.math.BigDecimal(value.getValue))
          catch case _: NumberFormatException => None
        case _ => None
    parsed.map { value =>
      val scaled = value.setScale(scale, java.math.RoundingMode.HALF_UP)
      ColumnLiteral.Decimal(precision, scale, scaled.unscaledValue().longValueExact())
    }

  /** A default cast to the value kind, as DuckDB casts it: rounding fractions, parsing text. */
  private def convertedDefault(expr: Expression, kind: ColumnKind): Option[ColumnLiteral] =
    SqlConvert.unwrap(expr) match
      case value: DoubleValue => realDefault(value.getValue, kind)
      case signed: SignedExpression if signed.getSign == '-' || signed.getSign == '+' =>
        SqlConvert.unwrap(signed.getExpression) match
          case number: LongValue =>
            if kind == ColumnKind.Bool then Some(ColumnLiteral.Bool(number.getValue != 0L))
            else
              Some(SqlExpr.literalFor(signedValue(number.getValue, signed.getSign == '-'), kind))
          case number: DoubleValue =>
            realDefault(signedValue(number.getValue, signed.getSign == '-'), kind)
          case _ => None
      case value: LongValue =>
        if kind == ColumnKind.Bool then Some(ColumnLiteral.Bool(value.getValue != 0L)) else None
      case value: StringValue => textDefault(value.getValue, kind)
      case value: BooleanValue => boolDefault(value.getValue, kind)
      case _ => None

  private def signedValue(value: Double, negative: Boolean): Double =
    if negative then -value else value

  private def signedValue(value: Long, negative: Boolean): Long =
    if negative then -value else value

  /** A real default for an integer or bool kind, rounded half away from zero. */
  private def realDefault(value: Double, kind: ColumnKind): Option[ColumnLiteral] =
    kind match
      case ColumnKind.Int32 | ColumnKind.Int64 =>
        Some(SqlExpr.literalFor(roundInt(value), kind))
      case ColumnKind.Bool => Some(ColumnLiteral.Bool(value != 0.0))
      case _ => None

  private def roundInt(value: Double): Long =
    if value >= 0.0 then Math.round(value) else -Math.round(-value)

  /** A boolean default cast to a numeric kind. */
  private def boolDefault(value: Boolean, kind: ColumnKind): Option[ColumnLiteral] =
    if kind == ColumnKind.Bool then Some(ColumnLiteral.Bool(value))
    else if numericKind(kind) then Some(SqlExpr.literalFor(if value then 1L else 0L, kind))
    else None

  /** A numeric text default parsed, then cast to the kind. */
  private def textDefault(text: String, kind: ColumnKind): Option[ColumnLiteral] =
    if !numericKind(kind) then None
    else
      try
        val parsed = new java.math.BigDecimal(text)
        kind match
          case ColumnKind.Decimal(precision, scale) =>
            val scaled = parsed.setScale(scale, java.math.RoundingMode.HALF_UP)
            Some(
              ColumnLiteral.Decimal(precision, scale, scaled.unscaledValue().longValueExact()),
            )
          case ColumnKind.Float32 => Some(ColumnLiteral.Float32(parsed.doubleValue.toFloat))
          case ColumnKind.Float64 => Some(ColumnLiteral.Float64(parsed.doubleValue))
          case ColumnKind.Int32 | ColumnKind.Int64 =>
            Some(
              SqlExpr.literalFor(
                parsed.setScale(0, java.math.RoundingMode.HALF_UP).longValueExact,
                kind,
              ),
            )
          case _ => None
      catch case _: NumberFormatException | _: ArithmeticException => None

  private def numericKind(kind: ColumnKind): Boolean =
    kind match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Decimal(_, _) =>
        true
      case _ => false
