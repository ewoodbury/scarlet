package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.internal.*

/**
 * What the planner believes about one column. `distinct` is an upper bound on the distinct values
 * its table had before any filter, which is what a join on the column divides by. `range` is the
 * inclusive span the footer gives an integer-like column, narrowed by filters. `expr` is the value
 * over the scan's columns, so the same predicate is not charged twice.
 */
private[execution] final case class ColumnEstimate(
    distinct: Double,
    range: Option[(Double, Double)],
    expr: Expr,
    aggregate: Boolean,
)

/**
 * Estimated rows of an operator, and of its columns.
 *
 * `rows` is after the filters on the path. `base` is before them, so it bounds how many distinct
 * keys the table had. A flag's `expr` reads `source`, the columns before any project, and
 * `charged` holds the flags already counted. Nothing here is read for a result: a wrong estimate
 * costs time, never rows.
 */
private[execution] final case class RowEstimate(
    rows: Double,
    base: Double,
    width: Int,
    column: Int => ColumnEstimate,
    source: Int => ColumnEstimate,
    charged: Set[Expr],
)

private[execution] object RowEstimate:

  /** An operator that starts new columns: a flag above it reads these. */
  private def fresh(
      rows: Double,
      base: Double,
      width: Int,
      column: Int => ColumnEstimate,
  ): RowEstimate =
    val named = (at: Int) => column(at).copy(expr = Expr.Col(at))
    RowEstimate(rows, base, width, named, named, Set.empty)

  /** `None` when a scan below does not know its size, or the operator is not estimated. */
  def of(op: PhysicalOp): Option[RowEstimate] = op match
    case PhysicalOp.Scan(_, _) =>
      for
        rows <- JoinCost.knownRows(op)
        fields <- WideLowering.fieldsOf(op)
      yield scan(op, rows.toDouble, fields.size)
    case PhysicalOp.WideFilter(child, column, compare) => of(child).map(filter(_, column, compare))
    case PhysicalOp.WideProject(child, steps, _) => of(child).map(steps.foldLeft(_)(step))
    case PhysicalOp.WideJoin(left, right, leftKey, rightKey, kind, _) =>
      for
        l <- of(left)
        r <- of(right)
      yield join(l, r, leftKey, rightKey, outerJoin(kind))
    case PhysicalOp.WideGroup(child, key, _, key2, _, _) =>
      grouped(op, child, key +: key2.toVector)
    case PhysicalOp.WideGroupList(child, keys, _) => grouped(op, child, keys)
    case PhysicalOp.WideSort(child, _) => of(child)
    case PhysicalOp.WideDistinct(child) => of(child)
    case PhysicalOp.Union(left, right) =>
      for
        l <- of(left)
        r <- of(right)
        if l.width == r.width
      yield union(l, r)
    case PhysicalOp.WideLimit(child, count, _) =>
      of(child).map(found => found.copy(rows = math.min(found.rows, count.toDouble)))
    case _ => None

  private def grouped(op: PhysicalOp, child: PhysicalOp, keys: Vector[Int]): Option[RowEstimate] =
    for
      input <- of(child)
      fields <- WideLowering.fieldsOf(op)
    yield group(input, keys, fields.size)

  private def outerJoin(kind: WideJoinKind): Boolean = kind match
    case WideJoinKind.BroadcastLeft | WideJoinKind.HashLeft => true
    case WideJoinKind.BroadcastInner | WideJoinKind.HashInner => false

  /** A footer range is read when a filter or a join asks for that column, once. */
  private final class Slot(make: => ColumnEstimate):
    lazy val value: ColumnEstimate = make

  private def scan(op: PhysicalOp, rows: Double, width: Int): RowEstimate =
    def range(at: Int): Option[(Double, Double)] = op match
      case PhysicalOp.Scan(_, stream: StreamedPartitions) => TableScanRun.streamedRange(stream, at)
      case _ => None
    def read(at: Int): ColumnEstimate =
      val span = range(at)
      val distinct = span.fold(rows)((low, high) => math.min(rows, high - low + 1.0))
      ColumnEstimate(math.max(distinct, 1.0), span, Expr.Col(at), aggregate = false)
    val slots = Vector.tabulate(width)(at => new Slot(read(at)))
    val whole = fresh(rows, rows, width, at => slots.lift(at).fold(unknown(rows, at))(_.value))
    val tests = op match
      case PhysicalOp.Scan(_, stream: StreamedPartitions) => TableScanRun.streamedTests(stream)
      case _ => Vector.empty[ScanTest]
    tests.foldLeft(whole) {
      case (left, ScanTest.Column(at, compare)) => filter(left, at, compare)
      case (left, ScanTest.Flag(expr)) => flagged(left, expr)
    }

  private def unknown(rows: Double, at: Int): ColumnEstimate =
    ColumnEstimate(math.max(rows, 1.0), None, Expr.Col(at), aggregate = false)

  private def step(input: RowEstimate, next: Step): RowEstimate = next match
    case Step.Filter(column, compare) => filter(input, column, compare)
    case Step.Project(spec) =>
      val from = spec.map(_._1)
      input.copy(
        width = from.size,
        column = at => from.lift(at).fold(unknown(input.rows, at))(input.column),
      )
    case Step.Compute(expr, _) =>
      val tree = Expr.substitute(Expr.of(expr), at => input.column(at).expr)
      val made = ColumnEstimate(math.max(input.rows, 1.0), None, tree, aggregate = false)
      input.copy(
        width = input.width + 1,
        column = at => if at == input.width then made else input.column(at),
      )

  /** Rows left by `compare` on `column`, with a range narrowed when the footer gave one. */
  def filter(input: RowEstimate, column: Int, compare: ColumnCompare): RowEstimate =
    val found = input.column(column)
    if holds(compare) then flagged(input, found.expr) else compared(input, column, found, compare)

  private def holds(compare: ColumnCompare): Boolean = compare match
    case ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)) => true
    case _ => false

  /** A stored boolean column keeps every row in the guess. A computed one is charged once. */
  private def flagged(input: RowEstimate, flag: Expr): RowEstimate = flag match
    case _: Expr.Call if !input.charged.contains(flag) =>
      input.copy(
        rows = input.rows * share(flag, input.source),
        charged = input.charged + flag,
      )
    case _ => input

  private def compared(
      input: RowEstimate,
      column: Int,
      found: ColumnEstimate,
      compare: ColumnCompare,
  ): RowEstimate =
    val narrowed = for
      span <- found.range
      value <- number(compare.literal)
      next <- narrow(span, compare.op, value)
    yield next
    narrowed match
      case Some((kept, share)) =>
        val after = found.copy(range = Some(kept))
        input.copy(
          rows = input.rows * share,
          column = at => if at == column then after else input.column(at),
        )
      case None =>
        val kept = input.copy(rows = input.rows * share(compare, found))
        listedRange(compare).fold(kept) { (low, high) =>
          val after = found.copy(range = Some((low, high)))
          kept.copy(column = at => if at == column then after else input.column(at))
        }

  /** The least and the greatest value of an `IN` list. */
  private def listedRange(compare: ColumnCompare): Option[(Double, Double)] =
    val values = compare match
      case ColumnCompare(CompareOp.Eq, ColumnLiteral.Int32s(listed)) => listed.map(_.toDouble)
      case ColumnCompare(CompareOp.Eq, ColumnLiteral.Int64s(listed)) => listed.map(_.toDouble)
      case ColumnCompare(CompareOp.Eq, ColumnLiteral.Dates(listed)) => listed.map(_.toDouble)
      case _ => Vector.empty[Double]
    values.minOption.zip(values.maxOption)

  private def narrow(
      span: (Double, Double),
      op: CompareOp,
      value: Double,
  ): Option[((Double, Double), Double)] =
    val (low, high) = span
    val width = high - low + 1.0
    def cut(from: Double, to: Double): Option[((Double, Double), Double)] =
      val start = math.max(low, from)
      val end = math.min(high, to)
      // An empty range still keeps one value's share, so an order never rests on a zero.
      if end < start then Some(((start, start), 1.0 / width))
      else Some(((start, end), (end - start + 1.0) / width))
    op match
      case CompareOp.Ge => cut(value, high)
      case CompareOp.Gt => cut(value + 1.0, high)
      case CompareOp.Le => cut(low, value)
      case CompareOp.Lt => cut(low, value - 1.0)
      case CompareOp.Eq => cut(value, value)
      case CompareOp.Ne | CompareOp.Like | CompareOp.Unlike => None

  /** The guess for a filter with no usable range. */
  private def share(compare: ColumnCompare, column: ColumnEstimate): Double =
    if column.aggregate && ordered(compare.op) then AggregateShare
    else
      compare.op match
        case CompareOp.Eq =>
          compare.literal match
            case _: ColumnLiteral.Bool => 1.0
            case ColumnLiteral.Int32s(values) => listed(values.size, column)
            case ColumnLiteral.Int64s(values) => listed(values.size, column)
            case ColumnLiteral.Dates(values) => listed(values.size, column)
            case ColumnLiteral.Utf8s(values) => math.min(1.0, EqualShare * values.size)
            case _ => EqualShare
        case CompareOp.Ne =>
          compare.literal match
            case _: ColumnLiteral.Bool => 1.0
            case _ => 1.0 - EqualShare
        case CompareOp.Gt | CompareOp.Ge | CompareOp.Lt | CompareOp.Le => RangeShare
        case CompareOp.Like => OtherShare
        case CompareOp.Unlike => 1.0 - OtherShare

  private def listed(size: Int, column: ColumnEstimate): Double =
    if column.range.isDefined then math.min(1.0, size / column.distinct)
    else math.min(1.0, EqualShare * size)

  private def ordered(op: CompareOp): Boolean = op match
    case CompareOp.Gt | CompareOp.Ge | CompareOp.Lt | CompareOp.Le => true
    case _ => false

  /** Share of rows a boolean expression keeps. `column` gives the operands' estimates. */
  def share(expr: Expr, column: Int => ColumnEstimate): Double = expr match
    case Expr.Call(ColumnExpr.And(l, r), args) => at(args, l, column) * at(args, r, column)
    case Expr.Call(ColumnExpr.Or(l, r), args) =>
      math.min(1.0, at(args, l, column) + at(args, r, column))
    case Expr.Call(ColumnExpr.Not(l), args) => math.max(0.05, 1.0 - at(args, l, column))
    case Expr.Call(ColumnExpr.IsNull(_), _) => EqualShare
    case Expr.Call(ColumnExpr.Compare(op, l, r), args) =>
      (args.lift(l), args.lift(r)) match
        case (Some(Expr.Col(a)), Some(Expr.Call(ColumnExpr.Lit(value), _))) =>
          literal(column(a), op, value)
        case (Some(Expr.Call(ColumnExpr.Lit(value), _)), Some(Expr.Col(a))) =>
          literal(column(a), reflected(op), value)
        case (Some(Expr.Col(a)), Some(Expr.Col(b))) if op == CompareOp.Eq =>
          1.0 / math.max(1.0, math.min(column(a).distinct, column(b).distinct))
        case _ => plain(op)
    case _ => 1.0

  private def at(args: Vector[Expr], index: Int, column: Int => ColumnEstimate): Double =
    args.lift(index).fold(1.0)(share(_, column))

  private def literal(column: ColumnEstimate, op: CompareOp, value: ColumnLiteral): Double =
    val narrowed = for
      span <- column.range
      number <- number(value)
      (_, kept) <- narrow(span, op, number)
    yield kept
    narrowed.getOrElse(if column.aggregate && ordered(op) then AggregateShare else plain(op))

  private def plain(op: CompareOp): Double = op match
    case CompareOp.Eq => EqualShare
    case CompareOp.Ne => 1.0 - EqualShare
    case CompareOp.Unlike => 1.0 - OtherShare
    case CompareOp.Like => OtherShare
    case CompareOp.Gt | CompareOp.Ge | CompareOp.Lt | CompareOp.Le => RangeShare

  private def reflected(op: CompareOp): CompareOp = op match
    case CompareOp.Like | CompareOp.Unlike => op
    case _ => CompareOp.reflect(op)

  private def join(
      left: RowEstimate,
      right: RowEstimate,
      leftKey: Int,
      rightKey: Int,
      outer: Boolean,
  ): RowEstimate =
    val keys = math.min(left.column(leftKey).distinct, right.column(rightKey).distinct)
    val matched = left.rows * right.rows / math.max(1.0, keys)
    val rows = if outer then math.max(matched, left.rows) else matched
    def column(at: Int): ColumnEstimate =
      if at < left.width then left.column(at)
      else
        val from = at - left.width
        right.column(if from >= rightKey then from + 1 else from)
    fresh(rows, math.max(left.base, right.base), left.width + right.width - 1, column)

  private def union(left: RowEstimate, right: RowEstimate): RowEstimate =
    def column(at: Int): ColumnEstimate =
      val (l, r) = (left.column(at), right.column(at))
      val span = for
        (a, b) <- l.range
        (c, d) <- r.range
      yield (math.min(a, c), math.max(b, d))
      val distinct = span.fold(l.distinct + r.distinct)((low, high) =>
        math.min(l.distinct + r.distinct, high - low + 1.0),
      )
      ColumnEstimate(distinct, span, Expr.Col(at), aggregate = false)
    fresh(left.rows + right.rows, left.base + right.base, left.width, column)

  /** The distinct values a filtered range still allows. */
  def left(column: ColumnEstimate): Double =
    column.range.fold(column.distinct)((low, high) => math.min(column.distinct, high - low + 1.0))

  private def group(input: RowEstimate, keys: Vector[Int], width: Int): RowEstimate =
    val combinations = keys.map(key => left(input.column(key))).foldLeft(1.0)(_ * _)
    val rows = math.min(input.rows, combinations)
    def column(at: Int): ColumnEstimate = keys.lift(at) match
      case Some(key) => input.column(key)
      case None => ColumnEstimate(math.max(rows, 1.0), None, Expr.Col(at), aggregate = true)
    fresh(rows, rows, width, column)

  private def number(literal: ColumnLiteral): Option[Double] = literal match
    case ColumnLiteral.Int32(value) => Some(value.toDouble)
    case ColumnLiteral.Int64(value) => Some(value.toDouble)
    case ColumnLiteral.Date(days) => Some(days.toDouble)
    case ColumnLiteral.Timestamp(micros) => Some(micros.toDouble)
    case ColumnLiteral.Decimal(_, _, value) => Some(value.toDouble)
    case _ => None

  /** Equality with one value of unknown frequency. */
  private val EqualShare = 0.05
  private val RangeShare = 1.0 / 3.0
  private val OtherShare = 0.1

  /** `HAVING sum(x) > n` keeps few groups in practice; a range guess would hide that. */
  private val AggregateShare = 0.05
