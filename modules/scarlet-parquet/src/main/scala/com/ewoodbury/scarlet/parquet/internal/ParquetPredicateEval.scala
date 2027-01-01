package com.ewoodbury.scarlet.parquet.internal

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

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

  private[parquet] type CodedEval = ParquetCodedEval.CodedEval
  private[parquet] type RowEval = ParquetScalarCompare.RowEval

  private[parquet] def dictionaryMayMatch(
      predicate: TablePredicate,
      dictionaries: Map[String, TextEntries],
  ): Boolean = ParquetCodedEval.dictionaryMayMatch(predicate, dictionaries)

  private[parquet] def coded(
      predicate: TablePredicate,
      columns: Map[String, CodedUtf8],
  ): Option[CodedEval] = ParquetCodedEval.coded(predicate, columns)

  private[parquet] def compiled(
      predicate: TablePredicate,
      columns: Map[String, WideColumn],
  ): RowEval = ParquetScalarCompare.compiled(predicate, columns)

  private def compare(
      column: WideColumn,
      op: TableCompareOp,
      literal: Cell,
      row: Int,
  ): Option[Boolean] = ParquetScalarCompare.compare(column, op, literal, row)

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
            ParquetOrderedBounds.selectSingle(found, op, literal, rows, length) match
              case Some(count) => count
              case None => selectGeneric(predicate, columns, rows, length)
          case None => selectAll(rows, length)
      case TablePredicate.And(left, right) =>
        (left, right) match
          case (TablePredicate.Compare(c1, o1, l1), TablePredicate.Compare(c2, o2, l2))
              if c1 == c2 =>
            columns.get(c1) match
              case Some(found) =>
                ParquetOrderedBounds.selectRange(found, o1, l1, o2, l2, rows, length) match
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
      case (ColumnKind.Time, Cell.Time(v)) => Some(v)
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
        case c: WideTime => Some(longRange(c.values, c.present, c.fullyPresent, low, high))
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
    val evaluator = ParquetScalarCompare.compiled(predicate, columns)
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
    val evaluators = compares.map(compare => ParquetScalarCompare.pairEval(compare, columns))
    @tailrec
    def keep(position: Int, out: Array[Int], kept: Int): Int =
      if position >= count then kept
      else if evaluators.forall(eval => eval(candidates(position)) != False) then
        out(kept) = candidates(position)
        keep(position + 1, out, kept + 1)
      else keep(position + 1, out, kept)
    val out = new Array[Int](count)
    (out, keep(0, out, 0))
