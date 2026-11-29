package com.ewoodbury.scarlet.columnar

import java.util.Arrays

/**
 * Rows whose predicate column is null.
 *
 * Inequality with false on a non-bool column is that compare. A present value does not pass. The
 * gathered row keeps every column's validity, so a null partner stays null and a stored zero stays
 * present.
 */
private[columnar] object AbsentFilter:

  def keep(batch: ColumnBatch, ordinal: Int): ColumnBatch =
    val column = columnAt(batch, ordinal)
    val chosen = absentRows(column)
    if chosen.length == 0 then empty(batch)
    else
      val columns = batch.columns.map(source => gather(source, chosen, chosen.length)).toVector
      new ColumnBatch(columns.map(_.logicalType), columns, chosen.length)

  private def columnAt(batch: ColumnBatch, ordinal: Int): Column =
    require(
      ordinal >= 0 && ordinal < batch.columns.size,
      s"column $ordinal outside width ${batch.columns.size}",
    )
    batch.columns(ordinal)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def absentRows(column: Column): Array[Int] =
    val keep = new Array[Int](column.length)
    var written = 0
    var row = 0
    while (row < column.length) {
      if (!column.isValid(row)) then
        keep(written) = row
        written += 1
      row += 1
    }
    Arrays.copyOf(keep, written)

  private def empty(batch: ColumnBatch): ColumnBatch =
    val columns = batch.columns.map(emptyLike).toVector
    new ColumnBatch(columns.map(_.logicalType), columns, 0)

  private def emptyLike(column: Column): Column =
    val missing = Validity.allValid(0)
    column match
      case _: Int32Column => Int32Column.of(Array.emptyIntArray, missing, 0)
      case _: Int64Column => Int64Column.of(Array.emptyLongArray, missing, 0)
      case _: Float64Column => Float64Column.of(Array.emptyDoubleArray, missing, 0)
      case _: Float32Column => Float32Column.of(Array.emptyFloatArray, missing, 0)
      case _: BoolColumn => BoolColumn.of(Array.emptyByteArray, missing, 0)
      case _: DictUtf8Column =>
        DictUtf8Column.of(Array.empty[String], Array.emptyIntArray, missing, 0)
      case source: DecimalColumn =>
        DecimalColumn.of(source.precision, source.scale, Array.emptyLongArray, missing, 0)

  private def gather(column: Column, rows: Array[Int], length: Int): Column =
    val present = new Array[Boolean](length)
    column match
      case source: Int32Column =>
        val values = new Array[Int](length)
        copyInts(source, rows, values, present, length)
        Int32Column.of(values, Validity.pack(length, row => present(row)), length)
      case source: Int64Column =>
        val values = new Array[Long](length)
        copyLongs(source, rows, values, present, length)
        Int64Column.of(values, Validity.pack(length, row => present(row)), length)
      case source: Float64Column =>
        val values = new Array[Double](length)
        copyDoubles(source, rows, values, present, length)
        Float64Column.of(values, Validity.pack(length, row => present(row)), length)
      case source: Float32Column =>
        val values = new Array[Float](length)
        copyFloats(source, rows, values, present, length)
        Float32Column.of(values, Validity.pack(length, row => present(row)), length)
      case source: BoolColumn =>
        val values = new Array[Byte](length)
        copyBytes(source, rows, values, present, length)
        BoolColumn.of(values, Validity.pack(length, row => present(row)), length)
      case source: DictUtf8Column =>
        val codes = new Array[Int](length)
        copyCodes(source, rows, codes, present, length)
        DictUtf8Column.of(
          source.dictionary,
          codes,
          Validity.pack(length, row => present(row)),
          length,
        )
      case source: DecimalColumn =>
        DecimalColumn.gather(source, rows, length, length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def copyInts(
      source: Int32Column,
      rows: Array[Int],
      dest: Array[Int],
      present: Array[Boolean],
      length: Int,
  ): Unit =
    var row = 0
    while (row < length) {
      val at = rows(row)
      if (source.isValid(at)) then
        dest(row) = source.values(at)
        present(row) = true
      row += 1
    }

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def copyLongs(
      source: Int64Column,
      rows: Array[Int],
      dest: Array[Long],
      present: Array[Boolean],
      length: Int,
  ): Unit =
    var row = 0
    while (row < length) {
      val at = rows(row)
      if (source.isValid(at)) then
        dest(row) = source.values(at)
        present(row) = true
      row += 1
    }

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def copyDoubles(
      source: Float64Column,
      rows: Array[Int],
      dest: Array[Double],
      present: Array[Boolean],
      length: Int,
  ): Unit =
    var row = 0
    while (row < length) {
      val at = rows(row)
      if (source.isValid(at)) then
        dest(row) = source.values(at)
        present(row) = true
      row += 1
    }

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def copyFloats(
      source: Float32Column,
      rows: Array[Int],
      dest: Array[Float],
      present: Array[Boolean],
      length: Int,
  ): Unit =
    var row = 0
    while (row < length) {
      val at = rows(row)
      if (source.isValid(at)) then
        dest(row) = source.values(at)
        present(row) = true
      row += 1
    }

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def copyBytes(
      source: BoolColumn,
      rows: Array[Int],
      dest: Array[Byte],
      present: Array[Boolean],
      length: Int,
  ): Unit =
    var row = 0
    while (row < length) {
      val at = rows(row)
      if (source.isValid(at)) then
        dest(row) = source.values(at)
        present(row) = true
      row += 1
    }

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def copyCodes(
      source: DictUtf8Column,
      rows: Array[Int],
      dest: Array[Int],
      present: Array[Boolean],
      length: Int,
  ): Unit =
    var row = 0
    while (row < length) {
      val at = rows(row)
      if (source.isValid(at)) then
        dest(row) = source.codes(at)
        present(row) = true
      row += 1
    }
