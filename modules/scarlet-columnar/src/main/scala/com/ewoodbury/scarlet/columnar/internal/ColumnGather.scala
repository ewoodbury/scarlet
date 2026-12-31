package com.ewoodbury.scarlet.columnar.internal

/**
 * Gathers rows of one column into a new column, in the order given. Moved out of
 * [[ColumnBatches]]; `ColumnBatches.gather` forwards here so existing call sites are unchanged.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object ColumnGather:

  /**
   * Rows `rows(0 until count)` of `column`, in that order, in a column of `capacity` slots. A null
   * slot stays zero and a bool is stored as 0 or 1. An all-present source skips the per-row
   * validity checks.
   */
  private[columnar] def gather(
      column: Column,
      rows: Array[Int],
      count: Int,
      capacity: Int,
  ): Column =
    val whole = Validity.livePresent(column.validity, column.length)
    column match
      case source: Int32Column => gatherInt32(source, rows, count, capacity, whole)
      case source: Int64Column => gatherInt64(source, rows, count, capacity, whole)
      case source: Float64Column => gatherFloat64(source, rows, count, capacity, whole)
      case source: Float32Column => gatherFloat32(source, rows, count, capacity, whole)
      case source: BoolColumn => gatherBool(source, rows, count, capacity, whole)
      case source: DictUtf8Column => gatherUtf8(source, rows, count, capacity, whole)
      case source: DecimalColumn => DecimalColumn.gather(source, rows, count, capacity)
      case source: DateColumn => gatherDate(source, rows, count, capacity, whole)
      case source: TimestampColumn => gatherTimestamp(source, rows, count, capacity, whole)
      case source: TimeColumn => gatherTime(source, rows, count, capacity, whole)
      case source: BinaryColumn => BinaryColumn.gather(source, rows, count, capacity)
      case source: UuidColumn => UuidColumn.gather(source, rows, count, capacity)
      case source: NestedColumn => NestedColumn.gather(source, rows, count, capacity)

  private inline def gatherValidity(
      source: Validity,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  )(inline present: (Int, Int) => Unit): Validity =
    if whole then
      var slot = 0
      while (slot < count) do
        present(slot, rows(slot))
        slot += 1
      Validity.prefixValid(capacity, count)
    else
      val dst = Validity.allocate(capacity)
      val src = source.words
      var slot = 0
      var word = 0L
      var wordAt = 0
      while (slot < count) do
        val row = rows(slot)
        if (Validity.isSet(src, row)) then
          present(slot, row)
          word |= 1L << (slot & 63)
        if (slot & 63) == 63 then
          dst(wordAt) = word
          word = 0L
          wordAt += 1
        slot += 1
      if (count & 63) != 0 then dst(wordAt) = word
      Validity.fromWords(dst, capacity)

  /** Gathers one numeric array through `gatherValidity`, keeping only present cells. */
  private inline def gatherNumeric[A <: Column, V: scala.reflect.ClassTag](
      source: A,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  )(inline valuesOf: A => Array[V])(inline build: (Array[V], Validity, Int) => A): A =
    val values = new Array[V](capacity)
    val src = valuesOf(source)
    val validity = gatherValidity(source.validity, rows, count, capacity, whole) { (slot, row) =>
      values(slot) = src(row)
    }
    build(values, validity, count)

  private def gatherInt32(
      source: Int32Column,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  ): Int32Column = gatherNumeric(source, rows, count, capacity, whole)(_.values)(Int32Column.of)

  private def gatherInt64(
      source: Int64Column,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  ): Int64Column = gatherNumeric(source, rows, count, capacity, whole)(_.values)(Int64Column.of)

  private def gatherFloat64(
      source: Float64Column,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  ): Float64Column =
    gatherNumeric(source, rows, count, capacity, whole)(_.values)(Float64Column.of)

  private def gatherFloat32(
      source: Float32Column,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  ): Float32Column =
    gatherNumeric(source, rows, count, capacity, whole)(_.values)(Float32Column.of)

  private def gatherBool(
      source: BoolColumn,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  ): BoolColumn =
    val values = new Array[Byte](capacity)
    val src = source.values
    if whole then
      // A present byte is stored as 0 or 1. Any other non-zero byte is still 1.
      val bulk = count - (count & 3)
      var slot = 0
      while slot < bulk do
        val a = src(rows(slot)).toInt
        val b = src(rows(slot + 1)).toInt
        val c = src(rows(slot + 2)).toInt
        val d = src(rows(slot + 3)).toInt
        values(slot) = ((a | -a) >>> 31).toByte
        values(slot + 1) = ((b | -b) >>> 31).toByte
        values(slot + 2) = ((c | -c) >>> 31).toByte
        values(slot + 3) = ((d | -d) >>> 31).toByte
        slot += 4
      while slot < count do
        val v = src(rows(slot)).toInt
        values(slot) = ((v | -v) >>> 31).toByte
        slot += 1
      BoolColumn.of(values, Validity.prefixValid(capacity, count), count)
    else
      val validity = gatherValidity(source.validity, rows, count, capacity, whole) { (slot, row) =>
        values(slot) = if src(row) != 0 then 1.toByte else 0.toByte
      }
      BoolColumn.of(values, validity, count)

  private def gatherUtf8(
      source: DictUtf8Column,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  ): DictUtf8Column =
    gatherNumeric(source, rows, count, capacity, whole)(_.codes) { (codes, validity, n) =>
      source.withCodes(codes, validity, n)
    }

  private def gatherDate(
      source: DateColumn,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  ): DateColumn = gatherNumeric(source, rows, count, capacity, whole)(_.values)(DateColumn.of)

  private def gatherTimestamp(
      source: TimestampColumn,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  ): TimestampColumn =
    gatherNumeric(source, rows, count, capacity, whole)(_.values)(TimestampColumn.of)

  private def gatherTime(
      source: TimeColumn,
      rows: Array[Int],
      count: Int,
      capacity: Int,
      whole: Boolean,
  ): TimeColumn = gatherNumeric(source, rows, count, capacity, whole)(_.values)(TimeColumn.of)
