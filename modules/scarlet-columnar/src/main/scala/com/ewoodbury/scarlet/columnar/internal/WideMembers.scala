package com.ewoodbury.scarlet.columnar.internal

import scala.annotation.tailrec
import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.ColumnLiteral

/**
 * Equality against a list of literals, and one literal against a Float32, date, timestamp, time,
 * binary, or uuid column.
 *
 * A null column value does not pass. A value passes when one literal equals it. An empty list
 * keeps nothing. A NaN is larger than every other number. A binary compares by content, and a uuid
 * by its two longs.
 */
private[scarlet] object WideMembers:

  def accepts(literal: ColumnLiteral): Boolean = literal match
    case ColumnLiteral.Int32s(_) | ColumnLiteral.Int64s(_) | ColumnLiteral.Float64s(_) |
        ColumnLiteral.Float32s(_) | ColumnLiteral.Bools(_) | ColumnLiteral.Utf8s(_) |
        ColumnLiteral.Dates(_) | ColumnLiteral.Timestamps(_) | ColumnLiteral.Times(_) |
        ColumnLiteral.Binaries(_) | ColumnLiteral.Uuids(_, _) | ColumnLiteral.Decimals(_, _, _) =>
      true
    case ColumnLiteral.Int32(_) | ColumnLiteral.Int64(_) | ColumnLiteral.Float64(_) |
        ColumnLiteral.Float32(_) | ColumnLiteral.Bool(_) | ColumnLiteral.Utf8(_) |
        ColumnLiteral.Date(_) | ColumnLiteral.Timestamp(_) | ColumnLiteral.Time(_) |
        ColumnLiteral.Binary(_) | ColumnLiteral.Uuid(_, _) | ColumnLiteral.Decimal(_, _, _) |
        ColumnLiteral.WideDecimal(_, _, _) =>
      false

  /** Whether `value` is one of `list` from `at` on. */
  @tailrec
  private[scarlet] def holds(list: Array[Long], value: Long, at: Int): Boolean =
    at < list.length && (list(at) == value || holds(list, value, at + 1))

  /**
   * A membership test for `values`, built once per filter: a linear scan for a short list, a
   * sorted array with a binary search for a long one. `holds` stays for the short case, where the
   * scan beats the sort.
   */
  private def longMembers(values: Array[Long]): ColumnKernel.Int64Predicate =
    if (values.length <= 8) then
      new ColumnKernel.Int64Predicate:
        def apply(value: Long): Boolean = holds(values, value, 0)
    else
      val sorted = values.clone().sorted
      new ColumnKernel.Int64Predicate:
        def apply(value: Long): Boolean = java.util.Arrays.binarySearch(sorted, value) >= 0

  /**
   * A membership test for Float64 values, with `==` semantics: a NaN never matches, and `-0.0`
   * matches `0.0`. A NaN is not a possible hit, so the sorted array only needs the zero
   * canonicalization.
   */
  private def float64Members(values: Array[Double]): ColumnKernel.Float64Predicate =
    if (values.length <= 8) then
      new ColumnKernel.Float64Predicate:
        def apply(value: Double): Boolean = values.contains(value)
    else
      val sorted = values.map(value => if (value == 0.0) then 0.0 else value).sorted
      new ColumnKernel.Float64Predicate:
        def apply(value: Double): Boolean =
          !value.isNaN &&
            java.util.Arrays.binarySearch(sorted, if (value == 0.0) then 0.0 else value) >= 0

  /**
   * A membership test for Float32 values, with `FloatOrder.same` semantics: any NaN matches any
   * NaN, and `-0.0` matches `0.0`. Canonicalizing the bits makes both fall out of a binary search;
   * `floatToIntBits` canonicalizes NaNs already.
   */
  private def float32Members(values: Array[Float]): Float => Boolean =
    val bits = values.map(value => canonicalFloatBits(value)).sorted
    value => java.util.Arrays.binarySearch(bits, canonicalFloatBits(value)) >= 0

  private def canonicalFloatBits(value: Float): Long =
    val bits = java.lang.Float.floatToIntBits(value).toLong
    if (bits == Int.MinValue.toLong) then 0L else bits

  def filter(batch: ColumnBatch, ordinal: Int, literal: ColumnLiteral): ColumnBatch =
    literal match
      case ColumnLiteral.Int32s(values) =>
        val members = longMembers(values.map(_.toLong).toArray)
        ColumnKernel.filterInt32(batch, ordinal, value => members(value.toLong))
      case ColumnLiteral.Int64s(values) =>
        val members = longMembers(values.toArray)
        ColumnKernel.filterInt64(batch, ordinal, members)
      case ColumnLiteral.Float64s(values) =>
        ColumnKernel.filterFloat64(batch, ordinal, float64Members(values.toArray))
      case ColumnLiteral.Float32s(values) =>
        filterFloat(batch, ordinal, float32Members(values.toArray))
      case ColumnLiteral.Bools(values) =>
        val hasTrue = values.contains(true)
        val hasFalse = values.contains(false)
        ColumnKernel.filterBool(batch, ordinal, value => if (value) then hasTrue else hasFalse)
      case ColumnLiteral.Utf8s(values) =>
        ColumnKernel.filterUtf8ByValues(batch, ordinal, values)
      case ColumnLiteral.Decimals(precision, scale, values) =>
        WideDecimal.oneOf(batch, ordinal, precision, scale, values)
      case ColumnLiteral.Dates(values) =>
        val members = longMembers(values.map(_.toLong).toArray)
        filterDate(batch, ordinal, value => members(value.toLong))
      case ColumnLiteral.Timestamps(values) =>
        val members = longMembers(values.toArray)
        filterTimestamp(batch, ordinal, value => members(value))
      case ColumnLiteral.Times(values) =>
        val members = longMembers(values.toArray)
        filterTime(batch, ordinal, value => members(value))
      case ColumnLiteral.Binaries(values) =>
        val members = values.toSet
        filterBinary(batch, ordinal, value => members.contains(value))
      case ColumnLiteral.Uuids(msbs, lssbs) =>
        val members = msbs.zip(lssbs).toSet
        filterUuid(batch, ordinal, (msb, lsb) => members.contains((msb, lsb)))
      case ColumnLiteral.Int32(_) | ColumnLiteral.Int64(_) | ColumnLiteral.Float64(_) |
          ColumnLiteral.Float32(_) | ColumnLiteral.Bool(_) | ColumnLiteral.Utf8(_) |
          ColumnLiteral.Date(_) | ColumnLiteral.Timestamp(_) | ColumnLiteral.Time(_) |
          ColumnLiteral.Binary(_) | ColumnLiteral.Uuid(_, _) | ColumnLiteral.Decimal(_, _, _) |
          ColumnLiteral.WideDecimal(_, _, _) =>
        throw new IllegalArgumentException("a list is not a filter")

  /** Keeps rows whose Float32 value passes `predicate`. A null does not, and is not passed in. */
  def filterFloat(batch: ColumnBatch, ordinal: Int, predicate: Float => Boolean): ColumnBatch =
    val column = typed[Float32Column](ColumnKernel.columnAt(batch, ordinal), ordinal, "Float32")
    keep(batch, ordinal, column.values, column.validity, column.length, predicate) {
      (values, count) =>
        Float32Column.of(values, Validity.prefixValid(column.length, count), count)
    }

  /** Keeps rows whose date passes `predicate`. A null does not, and is not passed in. */
  def filterDate(batch: ColumnBatch, ordinal: Int, predicate: Int => Boolean): ColumnBatch =
    val column = typed[DateColumn](ColumnKernel.columnAt(batch, ordinal), ordinal, "Date")
    keep(batch, ordinal, column.values, column.validity, column.length, predicate) {
      (values, count) =>
        DateColumn.of(values, Validity.prefixValid(column.length, count), count)
    }

  /** Keeps rows whose timestamp passes `predicate`. A null does not, and is not passed in. */
  def filterTimestamp(
      batch: ColumnBatch,
      ordinal: Int,
      predicate: Long => Boolean,
  ): ColumnBatch =
    val column =
      typed[TimestampColumn](ColumnKernel.columnAt(batch, ordinal), ordinal, "Timestamp")
    keep(batch, ordinal, column.values, column.validity, column.length, predicate) {
      (values, count) =>
        TimestampColumn.of(values, Validity.prefixValid(column.length, count), count)
    }

  /** Keeps rows whose time passes `predicate`. A null does not, and is not passed in. */
  def filterTime(batch: ColumnBatch, ordinal: Int, predicate: Long => Boolean): ColumnBatch =
    val column = typed[TimeColumn](ColumnKernel.columnAt(batch, ordinal), ordinal, "Time")
    keep(batch, ordinal, column.values, column.validity, column.length, predicate) {
      (values, count) =>
        TimeColumn.of(values, Validity.prefixValid(column.length, count), count)
    }

  /**
   * Keeps rows whose binary passes `predicate`. A null does not, and is not passed in. Each
   * present row's bytes are copied once, and the predicate owns the copy.
   */
  def filterBinary(
      batch: ColumnBatch,
      ordinal: Int,
      predicate: BinaryBytes => Boolean,
  ): ColumnBatch =
    val column = typed[BinaryColumn](ColumnKernel.columnAt(batch, ordinal), ordinal, "Binary")
    keepBySelection(
      batch,
      ordinal,
      column.validity,
      column.length,
      row => predicate(BinaryBytes.ofStored(column.value(row))),
    )((selection, count) => BinaryColumn.gather(column, selection, count, column.length))

  /**
   * Keeps rows whose uuid passes `predicate`. A null does not, and is not passed in. The predicate
   * receives the two longs of the row.
   */
  def filterUuid(
      batch: ColumnBatch,
      ordinal: Int,
      predicate: (Long, Long) => Boolean,
  ): ColumnBatch =
    val column = typed[UuidColumn](ColumnKernel.columnAt(batch, ordinal), ordinal, "Uuid")
    keepBySelection(
      batch,
      ordinal,
      column.validity,
      column.length,
      row => predicate(column.msbs(row), column.lssbs(row)),
    )((selection, count) => UuidColumn.gather(column, selection, count, column.length))

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def keepBySelection(
      batch: ColumnBatch,
      ordinal: Int,
      validity: Validity,
      length: Int,
      accept: Int => Boolean,
  )(build: (Array[Int], Int) => Column): ColumnBatch =
    val words = validity.words
    val selection = new Array[Int](length)
    var count = 0
    var row = 0
    while (row < length) {
      if (Validity.isSet(words, row) && accept(row)) then
        selection(count) = row
        count += 1
      row += 1
    }
    val filtered = build(selection, count)
    replace(batch, ordinal, filtered, selection, count, length)

  /**
   * Direct primitive scan shared by the int, long, and Float32 keeps. Inlined, so each kind stays
   * monomorphic; `build` runs once per call, after the scan.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private inline def keep[A: ClassTag](
      batch: ColumnBatch,
      ordinal: Int,
      in: Array[A],
      validity: Validity,
      length: Int,
      predicate: A => Boolean,
  )(build: (Array[A], Int) => Column): ColumnBatch =
    val words = validity.words
    val out = new Array[A](length)
    val selection = new Array[Int](length)
    var count = 0
    var row = 0
    while (row < length) {
      if (Validity.isSet(words, row)) then
        val value = in(row)
        if (predicate(value)) then
          out(count) = value
          selection(count) = row
          count += 1
      row += 1
    }
    val filtered = build(out, count)
    replace(batch, ordinal, filtered, selection, count, length)

  private def replace(
      batch: ColumnBatch,
      ordinal: Int,
      filtered: Column,
      selection: Array[Int],
      count: Int,
      length: Int,
  ): ColumnBatch =
    if (batch.columns.length == 1) then new ColumnBatch(batch.schema, Vector(filtered), count)
    else
      val columns = Vector.tabulate(batch.columns.length) { index =>
        if (index == ordinal) then filtered
        else ColumnKernel.compact(ColumnKernel.columnAt(batch, index), selection, count, length)
      }
      new ColumnBatch(batch.schema, columns, count)

  private def typed[A <: Column](
      column: Column,
      ordinal: Int,
      expected: String,
  )(using tag: scala.reflect.ClassTag[A]): A =
    tag
      .unapply(column)
      .getOrElse(
        throw new IllegalArgumentException(
          s"column $ordinal is ${column.logicalType}, expected $expected",
        ),
      )
