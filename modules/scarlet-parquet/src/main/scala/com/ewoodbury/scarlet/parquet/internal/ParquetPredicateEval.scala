package com.ewoodbury.scarlet.parquet.internal

import java.nio.charset.StandardCharsets

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.parquet.ColumnStatistics

/**
 * Evaluates a pushed [[TablePredicate]] over decoded predicate columns. A result of `None` means
 * the predicate cannot be decided for this row from the available columns or kind; the caller
 * keeps the row, so a row that might match is never dropped. The engine still evaluates the full
 * residual filter, so a `true` for a row that cannot match is harmless.
 */
private[parquet] object ParquetPredicateEval:

  /** A code-based predicate result: false, true, or undecided. */
  private[parquet] final val False: Byte = 0
  private[parquet] final val True: Byte = 1
  private[parquet] final val Unknown: Byte = 2

  /** Evaluates one row from dictionary codes instead of comparing strings per row. */
  private[parquet] trait CodedEval:
    def eval(row: Int): Byte

  /**
   * True when `predicate` may match a row whose columns have the given dictionaries. A chunk with
   * no matching dictionary entry and only dictionary-encoded data pages cannot match: a null row
   * never satisfies a comparison, and the supported forms are decided on dictionary entries.
   * Anything undecidable returns true, so a matching row is never skipped.
   */
  def dictionaryMayMatch(
      predicate: TablePredicate,
      dictionaries: Map[String, TextEntries],
  ): Boolean = predicate match
    case TablePredicate.Compare(column, op, value) =>
      value match
        case Cell.Utf8(constant) =>
          dictionaries.get(column) match
            case Some(entries) => entries.matching(op, constant).contains(true)
            case None => true
        case _ => true
    case TablePredicate.IsNull(_) | TablePredicate.IsNotNull(_) => true
    case TablePredicate.And(left, right) =>
      dictionaryMayMatch(left, dictionaries) && dictionaryMayMatch(right, dictionaries)
    case TablePredicate.Or(left, right) =>
      dictionaryMayMatch(left, dictionaries) || dictionaryMayMatch(right, dictionaries)
    case TablePredicate.Not(_) => true

  /**
   * Compiles `predicate` over dictionary-encoded UTF-8 columns into a code evaluator. Returns
   * `None` when any leaf needs another kind, an undecoded string column, or an unsupported form,
   * so the caller falls back to the general row evaluator.
   */
  def coded(
      predicate: TablePredicate,
      columns: Map[String, CodedUtf8],
  ): Option[CodedEval] = predicate match
    case TablePredicate.Compare(column, op, value) =>
      value match
        case Cell.Utf8(constant) =>
          columns.get(column).map { coded =>
            substringNeedle(constant) match
              case Some(needle) if op == TableCompareOp.Like || op == TableCompareOp.Unlike =>
                substringEval(coded, needle, op == TableCompareOp.Unlike)
              case _ =>
                val table = Array.tabulate(coded.dictionary.length) { code =>
                  if textMatches(op, coded.dictionary(code), constant) then True else False
                }
                val (codes, present, all) = (coded.codes, coded.present, coded.fullyPresent)
                new CodedEval:
                  def eval(row: Int): Byte =
                    if all || present(row) then table(codes(row)) else False
          }
        case _ => None
    case TablePredicate.IsNull(column) =>
      columns.get(column).map { coded =>
        val (present, all) = (coded.present, coded.fullyPresent)
        new CodedEval:
          def eval(row: Int): Byte = if all || present(row) then False else True
      }
    case TablePredicate.IsNotNull(column) =>
      columns.get(column).map { coded =>
        val (present, all) = (coded.present, coded.fullyPresent)
        new CodedEval:
          def eval(row: Int): Byte = if all || present(row) then True else False
      }
    case TablePredicate.And(left, right) =>
      for
        leftEval <- coded(left, columns)
        rightEval <- coded(right, columns)
      yield new CodedEval:
        def eval(row: Int): Byte =
          val leftValue = leftEval.eval(row)
          val rightValue = rightEval.eval(row)
          if leftValue == False || rightValue == False then False
          else if leftValue == True && rightValue == True then True
          else Unknown
    case TablePredicate.Or(left, right) =>
      for
        leftEval <- coded(left, columns)
        rightEval <- coded(right, columns)
      yield new CodedEval:
        def eval(row: Int): Byte =
          val leftValue = leftEval.eval(row)
          val rightValue = rightEval.eval(row)
          if leftValue == True || rightValue == True then True
          else if leftValue == False && rightValue == False then False
          else Unknown
    case TablePredicate.Not(input) =>
      coded(input, columns).map { inner =>
        new CodedEval:
          def eval(row: Int): Byte = inner.eval(row) match
            case False => True
            case True => False
            case _ => Unknown
      }

  /** The literal inside `%...%` when that middle contains no other `%` or `_`. */
  private def substringNeedle(pattern: String): Option[String] =
    val last = pattern.length - 1
    if pattern.length >= 2 && pattern.charAt(0) == '%' && pattern.charAt(last) == '%' then
      val middle = pattern.substring(1, last)
      if middle.indexOf('%') < 0 && middle.indexOf('_') < 0 then Some(middle) else None
    else None

  /**
   * One boolean per dictionary code. A null row is not a match: `NULL LIKE p` stays unknown and a
   * filter drops it. `NOT LIKE` flips the bit.
   */
  private def substringEval(coded: CodedUtf8, needle: String, unlike: Boolean): CodedEval =
    val hits = Array.tabulate(coded.dictionary.length) { code =>
      coded.dictionary(code).contains(needle)
    }
    val (codes, present, all) = (coded.codes, coded.present, coded.fullyPresent)
    new CodedEval:
      def eval(row: Int): Byte =
        if !all && !present(row) then False
        else if hits(codes(row)) != unlike then True
        else False

  private def textMatches(op: TableCompareOp, value: String, constant: String): Boolean =
    substringNeedle(constant) match
      case Some(needle) if op == TableCompareOp.Like => value.contains(needle)
      case Some(needle) if op == TableCompareOp.Unlike => !value.contains(needle)
      case _ => textCompare(op, value, constant).getOrElse(false)

  def eval(
      predicate: TablePredicate,
      columns: Map[String, WideColumn],
      row: Int,
  ): Option[Boolean] = predicate match
    case TablePredicate.Compare(column, op, literal) =>
      columns.get(column).flatMap(compare(_, op, literal, row))
    case TablePredicate.IsNull(column) =>
      columns.get(column).map(column => !column.isPresent(row))
    case TablePredicate.IsNotNull(column) =>
      columns.get(column).map(column => column.isPresent(row))
    case TablePredicate.And(left, right) =>
      (eval(left, columns, row), eval(right, columns, row)) match
        case (Some(false), _) | (_, Some(false)) => Some(false)
        case (Some(true), Some(true)) => Some(true)
        case _ => None
    case TablePredicate.Or(left, right) =>
      (eval(left, columns, row), eval(right, columns, row)) match
        case (Some(true), _) | (_, Some(true)) => Some(true)
        case (Some(false), Some(false)) => Some(false)
        case _ => None
    case TablePredicate.Not(input) =>
      eval(input, columns, row).map(value => !value)

  /**
   * Fills `rows` with the row indices the pushed predicate keeps, in row order, and returns how
   * many. A simple range on one ordered integer, date, or timestamp column runs a direct loop; any
   * other form uses the compiled evaluator, so undecided rows are still kept.
   */
  def select(
      predicate: TablePredicate,
      columns: Map[String, WideColumn],
      rows: Array[Int],
      length: Int,
  ): Int =
    predicate match
      case TablePredicate.Compare(column, op, literal) =>
        columns.get(column) match
          case Some(found) =>
            selectSingle(found, op, literal, rows, length) match
              case Some(count) => count
              case None => selectGeneric(predicate, columns, rows, length)
          case None => selectAll(rows, length)
      case TablePredicate.And(left, right) =>
        (left, right) match
          case (TablePredicate.Compare(c1, o1, l1), TablePredicate.Compare(c2, o2, l2))
              if c1 == c2 =>
            columns.get(c1) match
              case Some(found) =>
                selectRange(found, o1, l1, o2, l2, rows, length) match
                  case Some(count) => count
                  case None => selectGeneric(predicate, columns, rows, length)
              case None => selectAll(rows, length)
          case _ => selectGeneric(predicate, columns, rows, length)
      case _ => selectGeneric(predicate, columns, rows, length)

  /** One conjunct over candidate rows: writes kept rows to `out`, returns how many. */
  private[parquet] trait Stage:
    def keep(in: Array[Int], count: Int, out: Array[Int]): Int

  @SuppressWarnings(Array("org.wartremover.warts.All"))
  private[parquet] def rowStage(eval: RowEval): Stage = new Stage:
    def keep(in: Array[Int], count: Int, out: Array[Int]): Int =
      var at = 0
      var kept = 0
      while at < count do
        val row = in(at)
        if eval.eval(row) != False then
          out(kept) = row
          kept += 1
        at += 1
      kept

  /** The closed range `low` to `high`; empty when `low > high`. */
  private[parquet] final case class Range(low: Long, high: Long)

  /** The one range that `parts` leave of a column of `kind`, or None when they are not ranges. */
  private[parquet] def rangeOf(
      kind: ColumnKind,
      parts: Vector[(TableCompareOp, Cell)],
  ): Option[Range] =
    def bound(cell: Cell): Option[Long] = (kind, cell) match
      case (ColumnKind.Int32, Cell.Int32(v)) => Some(v.toLong)
      case (ColumnKind.Int64, Cell.Int64(v)) => Some(v)
      case (ColumnKind.Date, Cell.Date(v)) => Some(v.toLong)
      case (ColumnKind.Timestamp, Cell.Timestamp(v)) => Some(v)
      case (ColumnKind.Decimal(_, s), Cell.Decimal(_, t, v)) if t <= s =>
        try Some(Math.multiplyExact(v, DecimalRules.pow10(s - t)))
        catch case _: ArithmeticException => None
      case _ => None
    val nothing = Range(Long.MaxValue, Long.MinValue)
    def one(op: TableCompareOp, v: Long): Option[Range] = op match
      case TableCompareOp.Ge => Some(Range(v, Long.MaxValue))
      case TableCompareOp.Le => Some(Range(Long.MinValue, v))
      case TableCompareOp.Gt =>
        Some(if v == Long.MaxValue then nothing else Range(v + 1, Long.MaxValue))
      case TableCompareOp.Lt =>
        Some(if v == Long.MinValue then nothing else Range(Long.MinValue, v - 1))
      case TableCompareOp.Eq => Some(Range(v, v))
      case _ => None
    parts.foldLeft(Option(Range(Long.MinValue, Long.MaxValue))) { case (found, (op, cell)) =>
      for
        range <- found
        v <- bound(cell)
        next <- one(op, v)
      yield Range(math.max(range.low, next.low), math.min(range.high, next.high))
    }

  /** A closed long range for range compares on one ordered column, or None. */
  private[parquet] def rangeStage(
      column: WideColumn,
      parts: Vector[(TableCompareOp, Cell)],
  ): Option[Stage] =
    rangeOf(column.field.kind, parts).flatMap { range =>
      val (low, high) = (range.low, range.high)
      column match
        case c: WideInt32 => Some(intRange(c.values, c.present, c.fullyPresent, low, high))
        case c: WideDate => Some(intRange(c.values, c.present, c.fullyPresent, low, high))
        case c: WideInt64 => Some(longRange(c.values, c.present, c.fullyPresent, low, high))
        case c: WideTimestamp => Some(longRange(c.values, c.present, c.fullyPresent, low, high))
        case _ => None
    }

  @SuppressWarnings(Array("org.wartremover.warts.All"))
  private[parquet] def intRange(
      values: Array[Int],
      present: Array[Boolean],
      full: Boolean,
      low: Long,
      high: Long,
  ): Stage =
    (in, count, out) =>
      var at = 0
      var kept = 0
      if full then
        while at < count do
          val row = in(at)
          val v = values(row).toLong
          out(kept) = row
          kept += (if v >= low && v <= high then 1 else 0)
          at += 1
      else
        while at < count do
          val row = in(at)
          val v = values(row).toLong
          out(kept) = row
          kept += (if present(row) && v >= low && v <= high then 1 else 0)
          at += 1
      kept

  @SuppressWarnings(Array("org.wartremover.warts.All"))
  private[parquet] def longRange(
      values: Array[Long],
      present: Array[Boolean],
      full: Boolean,
      low: Long,
      high: Long,
  ): Stage =
    (in, count, out) =>
      var at = 0
      var kept = 0
      if full then
        while at < count do
          val row = in(at)
          val v = values(row)
          out(kept) = row
          kept += (if v >= low && v <= high then 1 else 0)
          at += 1
      else
        while at < count do
          val row = in(at)
          val v = values(row)
          out(kept) = row
          kept += (if present(row) && v >= low && v <= high then 1 else 0)
          at += 1
      kept

  private def selectGeneric(
      predicate: TablePredicate,
      columns: Map[String, WideColumn],
      rows: Array[Int],
      length: Int,
  ): Int =
    val evaluator = compiled(predicate, columns)
    @tailrec def loop(row: Int, count: Int): Int =
      if row >= length then count
      else if evaluator.eval(row) != False then
        rows(count) = row
        loop(row + 1, count + 1)
      else loop(row + 1, count)
    loop(0, 0)

  @tailrec private def selectAll(rows: Array[Int], length: Int, row: Int = 0): Int =
    if row >= length then length
    else
      rows(row) = row
      selectAll(rows, length, row + 1)

  private final case class OrderedBounds(
      low: Long,
      lowInclusive: Boolean,
      high: Long,
      highInclusive: Boolean,
      hasLow: Boolean,
      hasHigh: Boolean,
  )

  private val Unbounded = OrderedBounds(0L, false, 0L, false, hasLow = false, hasHigh = false)

  private def addBound(
      bounds: OrderedBounds,
      op: TableCompareOp,
      value: Long,
  ): Option[OrderedBounds] =
    op match
      case TableCompareOp.Gt => Some(raiseLow(bounds, value, inclusive = false))
      case TableCompareOp.Ge => Some(raiseLow(bounds, value, inclusive = true))
      case TableCompareOp.Lt => Some(lowerHigh(bounds, value, inclusive = false))
      case TableCompareOp.Le => Some(lowerHigh(bounds, value, inclusive = true))
      case TableCompareOp.Eq =>
        Some(lowerHigh(raiseLow(bounds, value, inclusive = true), value, inclusive = true))
      case TableCompareOp.Ne | TableCompareOp.Like | TableCompareOp.Unlike => None

  private def raiseLow(bounds: OrderedBounds, value: Long, inclusive: Boolean): OrderedBounds =
    if !bounds.hasLow || value > bounds.low then
      bounds.copy(low = value, lowInclusive = inclusive, hasLow = true)
    else if value == bounds.low then bounds.copy(lowInclusive = bounds.lowInclusive && inclusive)
    else bounds

  private def lowerHigh(bounds: OrderedBounds, value: Long, inclusive: Boolean): OrderedBounds =
    if !bounds.hasHigh || value < bounds.high then
      bounds.copy(high = value, highInclusive = inclusive, hasHigh = true)
    else if value == bounds.high then
      bounds.copy(highInclusive = bounds.highInclusive && inclusive)
    else bounds

  private def boundsOf(
      op1: TableCompareOp,
      value1: Long,
      op2: TableCompareOp,
      value2: Long,
  ): Option[OrderedBounds] =
    for
      first <- addBound(Unbounded, op1, value1)
      both <- addBound(first, op2, value2)
    yield both

  private def selectLongs(
      values: Array[Long],
      present: Array[Boolean],
      length: Int,
      bounds: OrderedBounds,
      rows: Array[Int],
  ): Int =
    @tailrec def loop(row: Int, count: Int): Int =
      if row >= length then count
      else
        val value = values(row)
        val above =
          !bounds.hasLow ||
            (if bounds.lowInclusive then value >= bounds.low else value > bounds.low)
        val below =
          !bounds.hasHigh ||
            (if bounds.highInclusive then value <= bounds.high else value < bounds.high)
        if present(row) && above && below then
          rows(count) = row
          loop(row + 1, count + 1)
        else loop(row + 1, count)
    loop(0, 0)

  private def selectInts(
      values: Array[Int],
      present: Array[Boolean],
      length: Int,
      bounds: OrderedBounds,
      rows: Array[Int],
  ): Int =
    @tailrec def loop(row: Int, count: Int): Int =
      if row >= length then count
      else
        val value = values(row).toLong
        val above =
          !bounds.hasLow ||
            (if bounds.lowInclusive then value >= bounds.low else value > bounds.low)
        val below =
          !bounds.hasHigh ||
            (if bounds.highInclusive then value <= bounds.high else value < bounds.high)
        if present(row) && above && below then
          rows(count) = row
          loop(row + 1, count + 1)
        else loop(row + 1, count)
    loop(0, 0)

  private def selectSingle(
      found: WideColumn,
      op: TableCompareOp,
      literal: Cell,
      rows: Array[Int],
      length: Int,
  ): Option[Int] =
    (found, literal) match
      case (c: WideInt64, Cell.Int64(value)) if c.field.kind == ColumnKind.Int64 =>
        addBound(Unbounded, op, value).map(bounds =>
          selectLongs(c.values, c.present, length, bounds, rows),
        )
      case (c: WideInt32, Cell.Int32(value)) =>
        addBound(Unbounded, op, value.toLong).map(bounds =>
          selectInts(c.values, c.present, length, bounds, rows),
        )
      case (c: WideDate, Cell.Date(value)) =>
        addBound(Unbounded, op, value.toLong).map(bounds =>
          selectInts(c.values, c.present, length, bounds, rows),
        )
      case (c: WideTimestamp, Cell.Timestamp(value)) =>
        addBound(Unbounded, op, value).map(bounds =>
          selectLongs(c.values, c.present, length, bounds, rows),
        )
      case (c: WideTime, Cell.Time(value)) =>
        addBound(Unbounded, op, value).map(bounds =>
          selectLongs(c.values, c.present, length, bounds, rows),
        )
      case _ => None

  private def selectRange(
      found: WideColumn,
      op1: TableCompareOp,
      lit1: Cell,
      op2: TableCompareOp,
      lit2: Cell,
      rows: Array[Int],
      length: Int,
  ): Option[Int] =
    (found, lit1, lit2) match
      case (c: WideInt64, Cell.Int64(a), Cell.Int64(b)) if c.field.kind == ColumnKind.Int64 =>
        boundsOf(op1, a, op2, b).map(bounds =>
          selectLongs(c.values, c.present, length, bounds, rows),
        )
      case (c: WideInt32, Cell.Int32(a), Cell.Int32(b)) =>
        boundsOf(op1, a.toLong, op2, b.toLong).map(bounds =>
          selectInts(c.values, c.present, length, bounds, rows),
        )
      case (c: WideDate, Cell.Date(a), Cell.Date(b)) =>
        boundsOf(op1, a.toLong, op2, b.toLong).map(bounds =>
          selectInts(c.values, c.present, length, bounds, rows),
        )
      case (c: WideTimestamp, Cell.Timestamp(a), Cell.Timestamp(b)) =>
        boundsOf(op1, a, op2, b).map(bounds =>
          selectLongs(c.values, c.present, length, bounds, rows),
        )
      case (c: WideTime, Cell.Time(a), Cell.Time(b)) =>
        boundsOf(op1, a, op2, b).map(bounds =>
          selectLongs(c.values, c.present, length, bounds, rows),
        )
      case _ => None

  /**
   * Keeps the candidate rows no column-to-column compare rejects. A null on either side never
   * matches, and a compare the decoded kinds cannot decide keeps the row, as with the literal
   * predicate.
   */
  def selectCompares(
      compares: Vector[ScanColumnCompare],
      columns: Map[String, WideColumn],
      candidates: Array[Int],
      count: Int,
  ): (Array[Int], Int) =
    val evaluators = compares.map(compare => pairEval(compare, columns))
    @tailrec
    def keep(position: Int, out: Array[Int], kept: Int): Int =
      if position >= count then kept
      else if evaluators.forall(eval => eval(candidates(position)) != False) then
        out(kept) = candidates(position)
        keep(position + 1, out, kept + 1)
      else keep(position + 1, out, kept)
    val out = new Array[Int](count)
    (out, keep(0, out, 0))

  /** Column-to-column compare over `Int` arrays: a null on either side never matches. */
  private def intPair(
      leftValues: Array[Int],
      leftPresent: Array[Boolean],
      rightValues: Array[Int],
      rightPresent: Array[Boolean],
      op: TableCompareOp,
  ): Int => Byte = row =>
    if !leftPresent(row) || !rightPresent(row) then False
    else orderedByte(op, Integer.compare(leftValues(row), rightValues(row)))

  /** Column-to-column compare over `Long` arrays: a null on either side never matches. */
  private def longPair(
      leftValues: Array[Long],
      leftPresent: Array[Boolean],
      rightValues: Array[Long],
      rightPresent: Array[Boolean],
      op: TableCompareOp,
  ): Int => Byte = row =>
    if !leftPresent(row) || !rightPresent(row) then False
    else orderedByte(op, java.lang.Long.compare(leftValues(row), rightValues(row)))

  private def pairEval(
      compare: ScanColumnCompare,
      columns: Map[String, WideColumn],
  ): Int => Byte =
    (columns.get(compare.left), columns.get(compare.right)) match
      case (Some(left: WideInt32), Some(right: WideInt32)) =>
        intPair(left.values, left.present, right.values, right.present, compare.op)
      case (Some(left: WideInt64), Some(right: WideInt64)) =>
        longPair(left.values, left.present, right.values, right.present, compare.op)
      case (Some(left: WideInt32), Some(right: WideInt64)) =>
        row =>
          if !left.present(row) || !right.present(row) then False
          else
            orderedByte(
              compare.op,
              java.lang.Long.compare(left.values(row).toLong, right.values(row)),
            )
      case (Some(left: WideInt64), Some(right: WideInt32)) =>
        row =>
          if !left.present(row) || !right.present(row) then False
          else
            orderedByte(
              compare.op,
              java.lang.Long.compare(left.values(row), right.values(row).toLong),
            )
      case (Some(left: WideDate), Some(right: WideDate)) =>
        intPair(left.values, left.present, right.values, right.present, compare.op)
      case (Some(left: WideTimestamp), Some(right: WideTimestamp)) =>
        longPair(left.values, left.present, right.values, right.present, compare.op)
      case (Some(left: WideTime), Some(right: WideTime)) =>
        longPair(left.values, left.present, right.values, right.present, compare.op)
      case (Some(left: WideFloat64), Some(right: WideFloat64)) =>
        row =>
          if !left.present(row) || !right.present(row) then False
          else
            val value = left.values(row)
            val other = right.values(row)
            if java.lang.Double.isNaN(value) || java.lang.Double.isNaN(other) then Unknown
            else floatByte(compare.op, value, other)
      case (Some(left: WideFloat32), Some(right: WideFloat32)) =>
        row =>
          if !left.present(row) || !right.present(row) then False
          else
            val value = left.values(row).toDouble
            val other = right.values(row).toDouble
            if java.lang.Double.isNaN(value) || java.lang.Double.isNaN(other) then Unknown
            else floatByte(compare.op, value, other)
      case (Some(left: WideFloat64), Some(right: WideFloat32)) =>
        row =>
          if !left.present(row) || !right.present(row) then False
          else
            val value = left.values(row)
            val other = right.values(row).toDouble
            if java.lang.Double.isNaN(value) || java.lang.Double.isNaN(other) then Unknown
            else floatByte(compare.op, value, other)
      case (Some(left: WideFloat32), Some(right: WideFloat64)) =>
        row =>
          if !left.present(row) || !right.present(row) then False
          else
            val value = left.values(row).toDouble
            val other = right.values(row)
            if java.lang.Double.isNaN(value) || java.lang.Double.isNaN(other) then Unknown
            else floatByte(compare.op, value, other)
      case _ => _ => Unknown

  /** A compiled row evaluator over decoded columns; no boxed cell or Option per row. */
  private[parquet] trait RowEval:
    def eval(row: Int): Byte

  private object UnknownEval extends RowEval:
    def eval(row: Int): Byte = Unknown

  private def boolByte(flag: Boolean): Byte = if flag then True else False

  private def orderedByte(op: TableCompareOp, order: Int): Byte = op match
    case TableCompareOp.Gt => boolByte(order > 0)
    case TableCompareOp.Ge => boolByte(order >= 0)
    case TableCompareOp.Lt => boolByte(order < 0)
    case TableCompareOp.Le => boolByte(order <= 0)
    case TableCompareOp.Eq => boolByte(order == 0)
    case TableCompareOp.Ne => boolByte(order != 0)
    case TableCompareOp.Like | TableCompareOp.Unlike => Unknown

  private def textByte(op: TableCompareOp, value: String, constant: String): Byte =
    op match
      case TableCompareOp.Gt => boolByte(TextRule.compare(value, constant) > 0)
      case TableCompareOp.Ge => boolByte(TextRule.compare(value, constant) >= 0)
      case TableCompareOp.Lt => boolByte(TextRule.compare(value, constant) < 0)
      case TableCompareOp.Le => boolByte(TextRule.compare(value, constant) <= 0)
      case TableCompareOp.Eq => boolByte(value == constant)
      case TableCompareOp.Ne => boolByte(value != constant)
      case TableCompareOp.Like => boolByte(LikeMatch.matches(value, constant))
      case TableCompareOp.Unlike => boolByte(!LikeMatch.matches(value, constant))

  private def floatByte(op: TableCompareOp, value: Double, constant: Double): Byte =
    op match
      case TableCompareOp.Gt => boolByte(value > constant)
      case TableCompareOp.Ge => boolByte(value >= constant)
      case TableCompareOp.Lt => boolByte(value < constant)
      case TableCompareOp.Le => boolByte(value <= constant)
      case TableCompareOp.Eq => boolByte(value == constant)
      case TableCompareOp.Ne => boolByte(value != constant)
      case TableCompareOp.Like | TableCompareOp.Unlike => Unknown

  def compiled(predicate: TablePredicate, columns: Map[String, WideColumn]): RowEval =
    predicate match
      case TablePredicate.Compare(column, op, literal) =>
        columns.get(column).map(compareEval(_, op, literal)).getOrElse(UnknownEval)
      case TablePredicate.IsNull(column) =>
        columns.get(column) match
          case Some(found) =>
            new RowEval:
              def eval(row: Int): Byte =
                if found.isPresent(row) then False else True
          case None => UnknownEval
      case TablePredicate.IsNotNull(column) =>
        columns.get(column) match
          case Some(found) =>
            new RowEval:
              def eval(row: Int): Byte =
                if found.isPresent(row) then True else False
          case None => UnknownEval
      case TablePredicate.And(left, right) =>
        val leftEval = compiled(left, columns)
        val rightEval = compiled(right, columns)
        new RowEval:
          def eval(row: Int): Byte =
            val first = leftEval.eval(row)
            val second = rightEval.eval(row)
            if first == False || second == False then False
            else if first == True && second == True then True
            else Unknown
      case TablePredicate.Or(left, right) =>
        val leftEval = compiled(left, columns)
        val rightEval = compiled(right, columns)
        new RowEval:
          def eval(row: Int): Byte =
            val first = leftEval.eval(row)
            val second = rightEval.eval(row)
            if first == True || second == True then True
            else if first == False && second == False then False
            else Unknown
      case TablePredicate.Not(input) =>
        val inner = compiled(input, columns)
        new RowEval:
          def eval(row: Int): Byte =
            inner.eval(row) match
              case False => True
              case True => False
              case _ => Unknown

  private def compareEval(
      column: WideColumn,
      op: TableCompareOp,
      literal: Cell,
  ): RowEval =
    val kind = column.field.kind
    val absence = kind != ColumnKind.Bool && op == TableCompareOp.Ne &&
      literal == Cell.Bool(false)
    val nullResult: Byte = if absence then True else False
    def presentResult(present: Array[Boolean], row: Int, value: Byte): Byte =
      if !present(row) then nullResult
      else if absence then False
      else value
    (kind, column, literal) match
      case (ColumnKind.Int32, found: WideInt32, Cell.Int32(constant)) =>
        val values = found.values
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(present, row, orderedByte(op, Integer.compare(values(row), constant)))
      case (ColumnKind.Int64, found: WideInt64, Cell.Int64(constant)) =>
        val values = found.values
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(
              present,
              row,
              orderedByte(op, java.lang.Long.compare(values(row), constant)),
            )
      case (ColumnKind.Float64, found: WideFloat64, Cell.Float64(constant)) =>
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(
              found.present,
              row,
              if java.lang.Double.isNaN(found.values(row)) || java.lang.Double.isNaN(constant)
              then Unknown
              else floatByte(op, found.values(row), constant),
            )
      case (ColumnKind.Float32, found: WideFloat32, Cell.Float32(constant)) =>
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(
              found.present,
              row,
              if java.lang.Float.isNaN(found.values(row)) || java.lang.Float.isNaN(constant)
              then Unknown
              else floatByte(op, found.values(row).toDouble, constant.toDouble),
            )
      case (ColumnKind.Bool, found: WideBool, Cell.Bool(constant)) =>
        val values = found.values
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(
              present,
              row,
              op match
                case TableCompareOp.Eq => boolByte(values(row) == constant)
                case TableCompareOp.Ne => boolByte(values(row) != constant)
                case _ => Unknown,
            )
      case (ColumnKind.Utf8, found: WideUtf8, Cell.Utf8(constant)) =>
        val values = found.values
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(present, row, textByte(op, values(row), constant))
      case (
            ColumnKind.Decimal(_, valueScale),
            found: WideInt64,
            Cell.Decimal(_, literalScale, constant),
          ) =>
        val values = found.values
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(
              present,
              row,
              orderedByte(
                op,
                DecimalRules.compare(values(row), valueScale, constant, literalScale),
              ),
            )
      case (ColumnKind.Date, found: WideDate, Cell.Date(constant)) =>
        val values = found.values
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(present, row, orderedByte(op, Integer.compare(values(row), constant)))
      case (ColumnKind.Timestamp, found: WideTimestamp, Cell.Timestamp(constant)) =>
        val values = found.values
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(
              present,
              row,
              orderedByte(op, java.lang.Long.compare(values(row), constant)),
            )
      case (ColumnKind.Time, found: WideTime, Cell.Time(constant)) =>
        val values = found.values
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(
              present,
              row,
              orderedByte(op, java.lang.Long.compare(values(row), constant)),
            )
      case (ColumnKind.Binary, found: WideBinary, Cell.Binary(constant)) =>
        val values = found.values
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(
              present,
              row,
              op match
                case TableCompareOp.Eq => boolByte(values(row) == constant)
                case TableCompareOp.Ne => boolByte(values(row) != constant)
                case _ => Unknown,
            )
      case (ColumnKind.Uuid, found: WideUuid, Cell.Uuid(constantMsb, constantLsb)) =>
        val msbs = found.msbs
        val lssbs = found.lssbs
        val present = found.present
        new RowEval:
          def eval(row: Int): Byte =
            presentResult(
              present,
              row,
              op match
                case TableCompareOp.Eq =>
                  boolByte(msbs(row) == constantMsb && lssbs(row) == constantLsb)
                case TableCompareOp.Ne =>
                  boolByte(msbs(row) != constantMsb || lssbs(row) != constantLsb)
                case _ => Unknown,
            )
      case _ => UnknownEval

  private def compare(
      column: WideColumn,
      op: TableCompareOp,
      literal: Cell,
      row: Int,
  ): Option[Boolean] =
    val kind = column.field.kind
    val absence = kind != ColumnKind.Bool && op == TableCompareOp.Ne && literal == Cell.Bool(false)
    if !column.isPresent(row) then Some(absence)
    else if absence then Some(false)
    else
      (kind, column, literal) match
        case (ColumnKind.Int32, found: WideInt32, Cell.Int32(constant)) =>
          signed(op, java.lang.Integer.compare(found.values(row), constant))
        case (ColumnKind.Int64, found: WideInt64, Cell.Int64(constant)) =>
          signed(op, java.lang.Long.compare(found.values(row), constant))
        case (ColumnKind.Float64, found: WideFloat64, Cell.Float64(constant)) =>
          val value = found.values(row)
          if java.lang.Double.isNaN(value) || java.lang.Double.isNaN(constant) then None
          else floatCompare(op, value, constant)
        case (ColumnKind.Float32, found: WideFloat32, Cell.Float32(constant)) =>
          val value = found.values(row)
          if java.lang.Float.isNaN(value) || java.lang.Float.isNaN(constant) then None
          else floatCompare(op, value.toDouble, constant.toDouble)
        case (ColumnKind.Bool, found: WideBool, Cell.Bool(constant)) =>
          val value = found.values(row)
          op match
            case TableCompareOp.Eq => Some(value == constant)
            case TableCompareOp.Ne => Some(value != constant)
            case _ => None
        case (ColumnKind.Utf8, found: WideUtf8, Cell.Utf8(constant)) =>
          textCompare(op, found.values(row), constant)
        case (
              ColumnKind.Decimal(_, valueScale),
              found: WideInt64,
              Cell.Decimal(_, literalScale, constant),
            ) =>
          signed(op, DecimalRules.compare(found.values(row), valueScale, constant, literalScale))
        case (ColumnKind.Date, found: WideDate, Cell.Date(constant)) =>
          signed(op, java.lang.Integer.compare(found.values(row), constant))
        case (ColumnKind.Timestamp, found: WideTimestamp, Cell.Timestamp(constant)) =>
          signed(op, java.lang.Long.compare(found.values(row), constant))
        case (ColumnKind.Time, found: WideTime, Cell.Time(constant)) =>
          signed(op, java.lang.Long.compare(found.values(row), constant))
        case (ColumnKind.Binary, found: WideBinary, Cell.Binary(constant)) =>
          val value = found.values(row)
          op match
            case TableCompareOp.Eq => Some(value == constant)
            case TableCompareOp.Ne => Some(value != constant)
            case _ => None
        case (
              ColumnKind.Uuid,
              found: WideUuid,
              Cell.Uuid(constantMsb, constantLsb),
            ) =>
          val msb = found.msbs(row)
          val lsb = found.lssbs(row)
          op match
            case TableCompareOp.Eq => Some(msb == constantMsb && lsb == constantLsb)
            case TableCompareOp.Ne => Some(msb != constantMsb || lsb != constantLsb)
            case _ => None
        case _ => None

  private def signed(op: TableCompareOp, order: Int): Option[Boolean] = op match
    case TableCompareOp.Gt => Some(order > 0)
    case TableCompareOp.Ge => Some(order >= 0)
    case TableCompareOp.Lt => Some(order < 0)
    case TableCompareOp.Le => Some(order <= 0)
    case TableCompareOp.Eq => Some(order == 0)
    case TableCompareOp.Ne => Some(order != 0)
    case TableCompareOp.Like | TableCompareOp.Unlike => None

  private def floatCompare(
      op: TableCompareOp,
      value: Double,
      constant: Double,
  ): Option[Boolean] = op match
    case TableCompareOp.Gt => Some(value > constant)
    case TableCompareOp.Ge => Some(value >= constant)
    case TableCompareOp.Lt => Some(value < constant)
    case TableCompareOp.Le => Some(value <= constant)
    case TableCompareOp.Eq => Some(value == constant)
    case TableCompareOp.Ne => Some(value != constant)
    case TableCompareOp.Like | TableCompareOp.Unlike => None

  private def textCompare(
      op: TableCompareOp,
      value: String,
      constant: String,
  ): Option[Boolean] = op match
    case TableCompareOp.Gt => Some(TextRule.compare(value, constant) > 0)
    case TableCompareOp.Ge => Some(TextRule.compare(value, constant) >= 0)
    case TableCompareOp.Lt => Some(TextRule.compare(value, constant) < 0)
    case TableCompareOp.Le => Some(TextRule.compare(value, constant) <= 0)
    case TableCompareOp.Eq => Some(value == constant)
    case TableCompareOp.Ne => Some(value != constant)
    case TableCompareOp.Like => Some(LikeMatch.matches(value, constant))
    case TableCompareOp.Unlike => Some(!LikeMatch.matches(value, constant))

  /**
   * Usable UTF-8 bounds for one column. An inexact side is dropped, and so is a deprecated side
   * whose order is unknown.
   */
  final case class TextBound(name: String, min: Option[Array[Byte]], max: Option[Array[Byte]])

  /**
   * One row group's page indexes, already checked to share one first-row sequence. `orders` is
   * empty when the file did not name a column order.
   */
  final case class IndexedPages(
      leaves: Vector[LeafSchema],
      orders: Vector[Boolean],
      locations: Vector[Vector[ParquetMeta.PageLocation]],
      stats: Vector[Vector[ParquetMeta.PageStats]],
      numRows: Long,
  )

  /**
   * `min_value` / `max_value` are ordered by the type. Deprecated `min` / `max` are used only when
   * the column order is the type order. A truncated side is dropped so a bound never excludes a
   * row that could still match.
   */
  def usableText(
      stats: ParquetMeta.ChunkStatistics,
      orderKnown: Boolean,
  ): (Option[Array[Byte]], Option[Array[Byte]]) =
    val min = if stats.minExact && (stats.minIsValue || orderKnown) then stats.minBytes else None
    val max = if stats.maxExact && (stats.maxIsValue || orderKnown) then stats.maxBytes else None
    (min, max)

  /**
   * Whether a row group can contain a match. Integer-like bounds and UTF-8 bounds are decided in
   * one walk, so an `OR` across a string and an integer is not required to fail both. `NOT` is
   * never pruned. A missing bound keeps the group.
   */
  def groupMayMatch(
      predicate: TablePredicate,
      schema: Vector[ColumnField],
      stats: Vector[ColumnStatistics],
      text: Vector[TextBound],
  ): Boolean = predicate match
    case TablePredicate.Compare(column, op, value) =>
      compareGroup(column, op, value, schema, stats, text)
    case TablePredicate.IsNull(column) =>
      stats.find(_.name == column) match
        case Some(found) => !found.nullCount.contains(0L)
        case None => true
    case TablePredicate.IsNotNull(column) =>
      stats.find(_.name == column) match
        case Some(found) => !found.allNull
        case None => true
    case TablePredicate.And(left, right) =>
      groupMayMatch(left, schema, stats, text) && groupMayMatch(right, schema, stats, text)
    case TablePredicate.Or(left, right) =>
      groupMayMatch(left, schema, stats, text) || groupMayMatch(right, schema, stats, text)
    case TablePredicate.Not(_) => true

  /**
   * Pages to read, or `None` when the predicate cannot skip a page. A mask is returned only when
   * at least one page is dropped. `NOT` does not skip. `AND` intersects and `OR` unions.
   */
  def pageKeep(predicate: TablePredicate, indexed: IndexedPages): Option[Vector[Boolean]] =
    pagesOf(predicate, indexed).filter(_.exists(_ == false))

  private def compareGroup(
      column: String,
      op: TableCompareOp,
      value: Cell,
      schema: Vector[ColumnField],
      stats: Vector[ColumnStatistics],
      text: Vector[TextBound],
  ): Boolean =
    val decided =
      for
        field <- schema.find(_.name == column)
        found <- stats.find(_.name == column)
      yield numericBound(field.kind, value) match
        case Some(bound) => compareLong(op, bound, found.min, found.max, found.allNull)
        case None =>
          text.find(_.name == column) match
            case Some(bound) =>
              value match
                case Cell.Utf8(constant) =>
                  compareUnsigned(
                    op,
                    constant.getBytes(StandardCharsets.UTF_8),
                    bound.min,
                    bound.max,
                    found.allNull,
                  )
                case _ => keepWithoutBound(op, found.allNull)
            case None => keepWithoutBound(op, found.allNull)
    decided.getOrElse(true)

  private def keepWithoutBound(op: TableCompareOp, allNull: Boolean): Boolean =
    op match
      case TableCompareOp.Like | TableCompareOp.Unlike => true
      case _ => !allNull

  private def compareLong(
      op: TableCompareOp,
      bound: Long,
      min: Option[Long],
      max: Option[Long],
      allNull: Boolean,
  ): Boolean =
    if allNull then false
    else
      op match
        case TableCompareOp.Gt => max.forall(_ > bound)
        case TableCompareOp.Ge => max.forall(_ >= bound)
        case TableCompareOp.Lt => min.forall(_ < bound)
        case TableCompareOp.Le => min.forall(_ <= bound)
        case TableCompareOp.Eq => min.forall(_ <= bound) && max.forall(_ >= bound)
        case TableCompareOp.Ne => !(min.contains(bound) && max.contains(bound))
        case TableCompareOp.Like | TableCompareOp.Unlike => true

  private def compareUnsigned(
      op: TableCompareOp,
      bound: Array[Byte],
      min: Option[Array[Byte]],
      max: Option[Array[Byte]],
      allNull: Boolean,
  ): Boolean =
    if allNull then false
    else
      op match
        case TableCompareOp.Gt =>
          max.forall(bytes => java.util.Arrays.compareUnsigned(bytes, bound) > 0)
        case TableCompareOp.Ge =>
          max.forall(bytes => java.util.Arrays.compareUnsigned(bytes, bound) >= 0)
        case TableCompareOp.Lt =>
          min.forall(bytes => java.util.Arrays.compareUnsigned(bytes, bound) < 0)
        case TableCompareOp.Le =>
          min.forall(bytes => java.util.Arrays.compareUnsigned(bytes, bound) <= 0)
        case TableCompareOp.Eq =>
          min.forall(bytes => java.util.Arrays.compareUnsigned(bytes, bound) <= 0) &&
          max.forall(bytes => java.util.Arrays.compareUnsigned(bytes, bound) >= 0)
        case TableCompareOp.Ne =>
          !(min.exists(bytes => java.util.Arrays.compareUnsigned(bytes, bound) == 0) &&
            max.exists(bytes => java.util.Arrays.compareUnsigned(bytes, bound) == 0))
        case TableCompareOp.Like | TableCompareOp.Unlike => true

  private def pagesOf(
      predicate: TablePredicate,
      indexed: IndexedPages,
  ): Option[Vector[Boolean]] = predicate match
    case TablePredicate.Not(_) => None
    case TablePredicate.And(left, right) =>
      (pagesOf(left, indexed), pagesOf(right, indexed)) match
        case (Some(leftMask), Some(rightMask)) => zipMask(leftMask, rightMask, _ && _)
        case (Some(leftMask), None) => Some(leftMask)
        case (None, Some(rightMask)) => Some(rightMask)
        case (None, None) => None
    case TablePredicate.Or(left, right) =>
      (pagesOf(left, indexed), pagesOf(right, indexed)) match
        case (Some(leftMask), Some(rightMask)) => zipMask(leftMask, rightMask, _ || _)
        case _ => None
    case TablePredicate.Compare(column, op, value) => comparePages(column, op, value, indexed)
    case TablePredicate.IsNull(column) => nullPages(column, wantNull = true, indexed)
    case TablePredicate.IsNotNull(column) => nullPages(column, wantNull = false, indexed)

  private def zipMask(
      left: Vector[Boolean],
      right: Vector[Boolean],
      join: (Boolean, Boolean) => Boolean,
  ): Option[Vector[Boolean]] =
    if left.length != right.length then None
    else Some(left.zip(right).map { (leftBit, rightBit) => join(leftBit, rightBit) })

  private def comparePages(
      column: String,
      op: TableCompareOp,
      value: Cell,
      indexed: IndexedPages,
  ): Option[Vector[Boolean]] =
    if op == TableCompareOp.Like || op == TableCompareOp.Unlike then None
    else
      leafAt(indexed, column).flatMap { (leaf, index) =>
        val locations =
          indexed.locations.lift(index).getOrElse(Vector.empty[ParquetMeta.PageLocation])
        val pages = indexed.stats.lift(index).getOrElse(Vector.empty[ParquetMeta.PageStats])
        if locations.length != pages.length || locations.isEmpty then None
        else if leaf.kind == ColumnKind.Utf8 && !indexed.orders.lift(index).contains(true) then
          None
        else
          Some(locations.zip(pages).zipWithIndex.map { case ((_, page), at) =>
            val rows = pageRows(locations, at, indexed.numRows)
            val allNull = page.nullPage || page.nullCount.contains(rows)
            numericBound(leaf.kind, value) match
              case Some(bound) =>
                compareLong(
                  op,
                  bound,
                  ParquetMeta.statLong(leaf.physical, page.min),
                  ParquetMeta.statLong(leaf.physical, page.max),
                  allNull,
                )
              case None =>
                (leaf.kind, value) match
                  case (ColumnKind.Utf8, Cell.Utf8(constant)) =>
                    compareUnsigned(
                      op,
                      constant.getBytes(StandardCharsets.UTF_8),
                      Some(page.min),
                      Some(page.max),
                      allNull,
                    )
                  case _ => true
          })
      }

  private def nullPages(
      column: String,
      wantNull: Boolean,
      indexed: IndexedPages,
  ): Option[Vector[Boolean]] =
    leafAt(indexed, column).flatMap { (_, index) =>
      val locations =
        indexed.locations.lift(index).getOrElse(Vector.empty[ParquetMeta.PageLocation])
      val pages = indexed.stats.lift(index).getOrElse(Vector.empty[ParquetMeta.PageStats])
      if locations.length != pages.length || locations.isEmpty then None
      else
        Some(locations.zip(pages).zipWithIndex.map { case ((_, page), at) =>
          val rows = pageRows(locations, at, indexed.numRows)
          if wantNull then !page.nullCount.contains(0L)
          else !(page.nullPage || page.nullCount.contains(rows))
        })
    }

  private def leafAt(indexed: IndexedPages, column: String): Option[(LeafSchema, Int)] =
    indexed.leaves.zipWithIndex.collectFirst {
      case (leaf, index) if leaf.name == column =>
        (leaf, index)
    }

  private def pageRows(
      locations: Vector[ParquetMeta.PageLocation],
      index: Int,
      numRows: Long,
  ): Long =
    val start = locations.lift(index).map(_.firstRow).getOrElse(0L)
    val end = locations.lift(index + 1).map(_.firstRow).getOrElse(numRows)
    end - start

  private def numericBound(kind: ColumnKind, value: Cell): Option[Long] = (kind, value) match
    case (ColumnKind.Int32, Cell.Int32(v)) => Some(v.toLong)
    case (ColumnKind.Int64, Cell.Int64(v)) => Some(v)
    case (ColumnKind.Date, Cell.Date(days)) => Some(days.toLong)
    case (ColumnKind.Timestamp, Cell.Timestamp(micros)) => Some(micros)
    case (ColumnKind.Decimal(_, scale), Cell.Decimal(_, cellScale, v)) if scale == cellScale =>
      Some(v)
    case _ => None
