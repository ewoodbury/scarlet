package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnCompare, ColumnLiteral, CompareOp}

/**
 * Equality against a list of literals, and one literal against a Float32, date, timestamp, time,
 * binary, or uuid column.
 *
 * A null column value does not pass. A value passes when one literal equals it. An empty list
 * keeps nothing. A NaN does not pass a Float32 compare. A binary compares by content, and a uuid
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
        ColumnLiteral.Binary(_) | ColumnLiteral.Uuid(_, _) | ColumnLiteral.Decimal(_, _, _) =>
      false

  def filter(batch: ColumnBatch, ordinal: Int, literal: ColumnLiteral): ColumnBatch =
    literal match
      case ColumnLiteral.Int32s(values) =>
        ColumnKernel.filterInt32(batch, ordinal, value => intMember(values)(value))
      case ColumnLiteral.Int64s(values) =>
        ColumnKernel.filterInt64(batch, ordinal, value => longMember(values)(value))
      case ColumnLiteral.Float64s(values) =>
        ColumnKernel.filterFloat64(batch, ordinal, value => doubleMember(values)(value))
      case ColumnLiteral.Float32s(_) =>
        val compare = ColumnCompare(CompareOp.Eq, literal)
        filterFloat(batch, ordinal, value => compare.keep(Cell.Float32(value)))
      case ColumnLiteral.Bools(values) =>
        ColumnKernel.filterBool(batch, ordinal, value => boolMember(values)(value))
      case ColumnLiteral.Utf8s(values) =>
        ColumnKernel.filterUtf8ByValues(batch, ordinal, values)
      case ColumnLiteral.Decimals(precision, scale, values) =>
        WideDecimal.oneOf(batch, ordinal, precision, scale, values)
      case ColumnLiteral.Dates(values) =>
        filterDate(batch, ordinal, intMember(values))
      case ColumnLiteral.Timestamps(values) =>
        filterTimestamp(batch, ordinal, longMember(values))
      case ColumnLiteral.Times(values) =>
        filterTime(batch, ordinal, longMember(values))
      case ColumnLiteral.Binaries(values) =>
        filterBinary(batch, ordinal, binaryMember(values))
      case ColumnLiteral.Uuids(msbs, lssbs) =>
        filterUuid(batch, ordinal, uuidMember(msbs, lssbs))
      case ColumnLiteral.Int32(_) | ColumnLiteral.Int64(_) | ColumnLiteral.Float64(_) |
          ColumnLiteral.Float32(_) | ColumnLiteral.Bool(_) | ColumnLiteral.Utf8(_) |
          ColumnLiteral.Date(_) | ColumnLiteral.Timestamp(_) | ColumnLiteral.Time(_) |
          ColumnLiteral.Binary(_) | ColumnLiteral.Uuid(_, _) | ColumnLiteral.Decimal(_, _, _) =>
        throw new IllegalArgumentException("a list is not a filter")

  /** Lists of four or fewer keep the linear scan; longer lists resolve into a set once. */
  private val setThreshold = 4

  private def intMember(values: Seq[Int]): Int => Boolean =
    if values.length <= setThreshold then value => values.contains(value)
    else
      val set = values.toSet
      value => set.contains(value)

  private def longMember(values: Seq[Long]): Long => Boolean =
    if values.length <= setThreshold then value => values.contains(value)
    else
      val set = values.toSet
      value => set.contains(value)

  private def boolMember(values: Seq[Boolean]): Boolean => Boolean =
    if values.length <= setThreshold then value => values.contains(value)
    else
      val set = values.toSet
      value => set.contains(value)

  /** `Seq.contains` uses primitive `==`: NaN never matches, and -0.0 matches 0.0. */
  private def doubleMember(values: Seq[Double]): Double => Boolean =
    if values.length <= setThreshold then value => values.contains(value)
    else
      val set = new java.util.HashSet[java.lang.Long]()
      values.foreach { value =>
        if !java.lang.Double.isNaN(value) then
          val _ = set.add(java.lang.Long.valueOf(canonicalBits(value)))
      }
      value =>
        !java.lang.Double.isNaN(value) && set.contains(
          java.lang.Long.valueOf(canonicalBits(value)),
        )

  private def canonicalBits(value: Double): Long =
    if value == 0.0 then 0L else java.lang.Double.doubleToLongBits(value)

  private def binaryMember(values: Seq[BinaryBytes]): BinaryBytes => Boolean =
    if values.length <= setThreshold then value => values.contains(value)
    else
      val set = values.toSet
      value => set.contains(value)

  private def uuidMember(msbs: Seq[Long], lssbs: Seq[Long]): (Long, Long) => Boolean =
    if msbs.length <= setThreshold then (msb, lsb) => msbs.zip(lssbs).contains((msb, lsb))
    else
      val byMsb = new java.util.HashMap[java.lang.Long, java.util.HashSet[java.lang.Long]]()
      msbs.zip(lssbs).foreach { (msb, lsb) =>
        val key = java.lang.Long.valueOf(msb)
        val bucket = byMsb.get(key)
        if bucket == null then
          val fresh = new java.util.HashSet[java.lang.Long]()
          val _ = fresh.add(java.lang.Long.valueOf(lsb))
          val _ = byMsb.put(key, fresh)
        else
          val _ = bucket.add(java.lang.Long.valueOf(lsb))
      }
      (msb, lsb) =>
        val bucket = byMsb.get(java.lang.Long.valueOf(msb))
        bucket != null && bucket.contains(java.lang.Long.valueOf(lsb))

  /** Keeps rows whose Float32 value passes `predicate`. A null does not, and is not passed in. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def filterFloat(batch: ColumnBatch, ordinal: Int, predicate: Float => Boolean): ColumnBatch =
    val column = typed[Float32Column](ColumnKernel.columnAt(batch, ordinal), ordinal, "Float32")
    val length = column.length
    val in = column.values
    val words = column.validity.words
    val out = new Array[Float](length)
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
    val filtered = Float32Column.of(out, Validity.prefixValid(length, count), count)
    if (batch.columns.length == 1) then new ColumnBatch(batch.schema, Vector(filtered), count)
    else
      val columns = Vector.tabulate(batch.columns.length) { index =>
        if (index == ordinal) then filtered
        else ColumnKernel.compact(ColumnKernel.columnAt(batch, index), selection, count, length)
      }
      new ColumnBatch(batch.schema, columns, count)

  /** Keeps rows whose date passes `predicate`. A null does not, and is not passed in. */
  def filterDate(batch: ColumnBatch, ordinal: Int, predicate: Int => Boolean): ColumnBatch =
    val column = typed[DateColumn](ColumnKernel.columnAt(batch, ordinal), ordinal, "Date")
    keepInts(batch, ordinal, column.values, column.validity, column.length, predicate) {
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
    keepLongs(batch, ordinal, column.values, column.validity, column.length, predicate) {
      (values, count) =>
        TimestampColumn.of(values, Validity.prefixValid(column.length, count), count)
    }

  /** Keeps rows whose time passes `predicate`. A null does not, and is not passed in. */
  def filterTime(batch: ColumnBatch, ordinal: Int, predicate: Long => Boolean): ColumnBatch =
    val column = typed[TimeColumn](ColumnKernel.columnAt(batch, ordinal), ordinal, "Time")
    keepLongs(batch, ordinal, column.values, column.validity, column.length, predicate) {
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

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def keepInts(
      batch: ColumnBatch,
      ordinal: Int,
      in: Array[Int],
      validity: Validity,
      length: Int,
      predicate: Int => Boolean,
  )(build: (Array[Int], Int) => Column): ColumnBatch =
    val words = validity.words
    val out = new Array[Int](length)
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

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def keepLongs(
      batch: ColumnBatch,
      ordinal: Int,
      in: Array[Long],
      validity: Validity,
      length: Int,
      predicate: Long => Boolean,
  )(build: (Array[Long], Int) => Column): ColumnBatch =
    val words = validity.words
    val out = new Array[Long](length)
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
