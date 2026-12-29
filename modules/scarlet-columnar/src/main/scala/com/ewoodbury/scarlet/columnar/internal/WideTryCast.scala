package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * `TRY_CAST` over a wide batch: the same conversions as `WideExpr.cast`, but a present value that
 * does not parse or does not fit becomes null for that row instead of failing the batch. A float
 * or double to an integer rounds half away from zero on the exact binary value, the way DuckDB
 * does. A decimal to an integer rounds the same way. A null slot stays null.
 *
 * The column type is matched once per batch, never per row. A `DictUtf8Column` operand is parsed
 * once per dictionary entry into a primitive array plus an ok bitmap, then filled by code with a
 * plain loop. Every other source is read through a typed accessor in the same shape. No `Option`,
 * boxing, or closure is used per row.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideTryCast:
  /**
   * `TRY_CAST`: the same conversions as [[cast]], but a present value that does not parse or does
   * not fit becomes null for that row instead of failing the batch. A float or double to an
   * integer rounds half away from zero on the exact binary value, the way DuckDB does. A decimal
   * to an integer rounds the same way. A null slot stays null.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def tryCast(column: Column, to: ColumnKind, length: Int): Column =
    to match
      case ColumnKind.Binary =>
        column match
          case values: BinaryColumn => values
          case _ =>
            throw new IllegalArgumentException(s"cannot cast ${column.logicalType} to binary")
      case ColumnKind.Uuid =>
        column match
          case values: UuidColumn => values
          case _ =>
            throw new IllegalArgumentException(s"cannot cast ${column.logicalType} to uuid")
      case _ => fill(column, to, length)

  /** The nine convertible targets, with the column type matched once per batch. */
  private def fill(column: Column, to: ColumnKind, length: Int): Column =
    val live = presence(column, length)
    column match
      case texts: DictUtf8Column => dictFill(texts, to, length, live)
      case values: Int32Column => int32Fill(values, to, length, live)
      case values: Int64Column => int64Fill(values, to, length, live)
      case values: Float32Column => float32Fill(values, to, length, live)
      case values: Float64Column => float64Fill(values, to, length, live)
      case values: DecimalColumn => decimalFill(values, to, length, live)
      case values: BoolColumn => boolFill(values, to, length, live)
      case values: DateColumn => dateFill(values, to, length, live)
      case values: TimestampColumn => timestampFill(values, to, length, live)
      case values: TimeColumn => timeFill(values, to, length, live)
      case _ => nullsOf(to, length)

  /** A column of the target kind with every row null, for a source that does not convert. */
  private def nullsOf(to: ColumnKind, length: Int): Column =
    val absent = new Array[Boolean](length)
    to match
      case ColumnKind.Int32 =>
        Int32Column.of(new Array[Int](length), Validity.packed(absent), length)
      case ColumnKind.Int64 =>
        Int64Column.of(new Array[Long](length), Validity.packed(absent), length)
      case ColumnKind.Float32 =>
        Float32Column.of(new Array[Float](length), Validity.packed(absent), length)
      case ColumnKind.Float64 =>
        Float64Column.of(new Array[Double](length), Validity.packed(absent), length)
      case ColumnKind.Decimal(precision, scale) =>
        DecimalColumn.of(
          precision,
          scale,
          new Array[Long](length),
          Validity.packed(absent),
          length,
        )
      case ColumnKind.Utf8 => DictUtf8Column.fromIterable(new Array[String](length))
      case ColumnKind.Date =>
        DateColumn.of(new Array[Int](length), Validity.packed(absent), length)
      case ColumnKind.Timestamp =>
        TimestampColumn.of(new Array[Long](length), Validity.packed(absent), length)
      case ColumnKind.Time =>
        TimeColumn.of(new Array[Long](length), Validity.packed(absent), length)
      case _ => throw new IllegalArgumentException(s"cannot cast to $to")

  // -- Dictionary operands: parse each entry once, then fill by code. --------------------------

  private def dictFill(
      texts: DictUtf8Column,
      to: ColumnKind,
      length: Int,
      live: Array[Boolean],
  ): Column =
    to match
      case ColumnKind.Int32 =>
        val values = new Array[Int](texts.dictionary.length)
        val ok = new Array[Boolean](texts.dictionary.length)
        var entry = 0
        while (entry < texts.dictionary.length) {
          try
            values(entry) = intOf(texts.dictionary(entry))
            ok(entry) = true
          catch case _: IllegalArgumentException => ()
          entry += 1
        }
        val out = new Array[Int](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && ok(texts.codes(row))) then
            out(row) = values(texts.codes(row))
            present(row) = true
          row += 1
        }
        Int32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Int64 =>
        val values = new Array[Long](texts.dictionary.length)
        val ok = new Array[Boolean](texts.dictionary.length)
        var entry = 0
        while (entry < texts.dictionary.length) {
          try
            values(entry) = longOf(texts.dictionary(entry))
            ok(entry) = true
          catch case _: IllegalArgumentException => ()
          entry += 1
        }
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && ok(texts.codes(row))) then
            out(row) = values(texts.codes(row))
            present(row) = true
          row += 1
        }
        Int64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Float32 =>
        val values = new Array[Float](texts.dictionary.length)
        val ok = new Array[Boolean](texts.dictionary.length)
        var entry = 0
        while (entry < texts.dictionary.length) {
          try
            values(entry) = floatOf(texts.dictionary(entry))
            ok(entry) = true
          catch case _: IllegalArgumentException => ()
          entry += 1
        }
        val out = new Array[Float](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && ok(texts.codes(row))) then
            out(row) = values(texts.codes(row))
            present(row) = true
          row += 1
        }
        Float32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Float64 =>
        val values = new Array[Double](texts.dictionary.length)
        val ok = new Array[Boolean](texts.dictionary.length)
        var entry = 0
        while (entry < texts.dictionary.length) {
          try
            values(entry) = doubleOf(texts.dictionary(entry))
            ok(entry) = true
          catch case _: IllegalArgumentException => ()
          entry += 1
        }
        val out = new Array[Double](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && ok(texts.codes(row))) then
            out(row) = values(texts.codes(row))
            present(row) = true
          row += 1
        }
        Float64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Decimal(precision, scale) =>
        val values = new Array[Long](texts.dictionary.length)
        val ok = new Array[Boolean](texts.dictionary.length)
        var entry = 0
        while (entry < texts.dictionary.length) {
          val body = trimmed(texts.dictionary(entry))
          WideNumberText.decimalOf(body) match
            case Some(value) =>
              try
                values(entry) = scaled(value, precision, scale)
                ok(entry) = true
              catch case _: IllegalArgumentException | _: ArithmeticException => ()
            case None => ()
          entry += 1
        }
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && ok(texts.codes(row))) then
            out(row) = values(texts.codes(row))
            present(row) = true
          row += 1
        }
        DecimalColumn.of(precision, scale, out, Validity.packed(present), length)
      case ColumnKind.Utf8 =>
        val values = new Array[String](length)
        var row = 0
        while (row < length) {
          if (live(row)) then values(row) = texts.dictionary(texts.codes(row))
          row += 1
        }
        // Null slots are absent, as in `cast`. DictUtf8Column.fromIterable takes null entries.
        DictUtf8Column.fromIterable(values)
      case ColumnKind.Date =>
        val values = new Array[Int](texts.dictionary.length)
        val ok = new Array[Boolean](texts.dictionary.length)
        var entry = 0
        while (entry < texts.dictionary.length) {
          DateRule.parseDay(texts.dictionary(entry)) match
            case Some(days) =>
              values(entry) = days
              ok(entry) = true
            case None => ()
          entry += 1
        }
        val out = new Array[Int](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && ok(texts.codes(row))) then
            out(row) = values(texts.codes(row))
            present(row) = true
          row += 1
        }
        DateColumn.of(out, Validity.packed(present), length)
      case ColumnKind.Timestamp =>
        val values = new Array[Long](texts.dictionary.length)
        val ok = new Array[Boolean](texts.dictionary.length)
        var entry = 0
        while (entry < texts.dictionary.length) {
          val text = texts.dictionary(entry)
          DateRule.parseMicros(text) match
            case Some(micros) =>
              values(entry) = micros
              ok(entry) = true
            case None =>
              DateRule.parseDay(text) match
                case Some(days) =>
                  values(entry) = days.toLong * MicrosPerDay
                  ok(entry) = true
                case None => ()
          entry += 1
        }
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && ok(texts.codes(row))) then
            out(row) = values(texts.codes(row))
            present(row) = true
          row += 1
        }
        TimestampColumn.of(out, Validity.packed(present), length)
      case ColumnKind.Time =>
        val values = new Array[Long](texts.dictionary.length)
        val ok = new Array[Boolean](texts.dictionary.length)
        var entry = 0
        while (entry < texts.dictionary.length) {
          DateRule.parseTime(texts.dictionary(entry)) match
            case Some(micros) =>
              values(entry) = micros
              ok(entry) = true
            case None => ()
          entry += 1
        }
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && ok(texts.codes(row))) then
            out(row) = values(texts.codes(row))
            present(row) = true
          row += 1
        }
        TimeColumn.of(out, Validity.packed(present), length)
      case _ => nullsOf(to, length)

  // -- Typed sources: one target match per batch, typed accessors in the row loop. -------------

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def int32Fill(
      values: Int32Column,
      to: ColumnKind,
      length: Int,
      live: Array[Boolean],
  ): Column =
    to match
      case ColumnKind.Int32 =>
        val out = new Array[Int](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            out(row) = values.values(row)
            present(row) = true
          row += 1
        }
        Int32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Int64 =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            out(row) = values.values(row).toLong
            present(row) = true
          row += 1
        }
        Int64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Float32 =>
        val out = new Array[Float](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            out(row) = values.values(row).toFloat
            present(row) = true
          row += 1
        }
        Float32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Float64 =>
        val out = new Array[Double](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            out(row) = values.values(row).toDouble
            present(row) = true
          row += 1
        }
        Float64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Decimal(precision, scale) =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && decimalFromInt32(values, row, precision, scale, out)) then
            present(row) = true
          row += 1
        }
        DecimalColumn.of(precision, scale, out, Validity.packed(present), length)
      case ColumnKind.Utf8 =>
        val texts = new Array[String](length)
        var row = 0
        while (row < length) {
          if (live(row)) then texts(row) = values.values(row).toString
          row += 1
        }
        DictUtf8Column.fromIterable(texts)
      case _ => nullsOf(to, length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def int64Fill(
      values: Int64Column,
      to: ColumnKind,
      length: Int,
      live: Array[Boolean],
  ): Column =
    to match
      case ColumnKind.Int32 =>
        val out = new Array[Int](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && intFromInt64(values, row, out)) then present(row) = true
          row += 1
        }
        Int32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Int64 =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            out(row) = values.values(row)
            present(row) = true
          row += 1
        }
        Int64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Float32 =>
        val out = new Array[Float](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            out(row) = values.values(row).toFloat
            present(row) = true
          row += 1
        }
        Float32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Float64 =>
        val out = new Array[Double](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            out(row) = values.values(row).toDouble
            present(row) = true
          row += 1
        }
        Float64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Decimal(precision, scale) =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && decimalFromInt64(values, row, precision, scale, out)) then
            present(row) = true
          row += 1
        }
        DecimalColumn.of(precision, scale, out, Validity.packed(present), length)
      case ColumnKind.Utf8 =>
        val texts = new Array[String](length)
        var row = 0
        while (row < length) {
          if (live(row)) then texts(row) = values.values(row).toString
          row += 1
        }
        DictUtf8Column.fromIterable(texts)
      case _ => nullsOf(to, length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def float32Fill(
      values: Float32Column,
      to: ColumnKind,
      length: Int,
      live: Array[Boolean],
  ): Column =
    to match
      case ColumnKind.Int32 =>
        val out = new Array[Int](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && intFromFloat32(values, row, out)) then present(row) = true
          row += 1
        }
        Int32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Int64 =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && longFromFloat32(values, row, out)) then present(row) = true
          row += 1
        }
        Int64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Float32 =>
        val out = new Array[Float](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            out(row) = values.values(row)
            present(row) = true
          row += 1
        }
        Float32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Float64 =>
        val out = new Array[Double](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            out(row) = values.values(row).toDouble
            present(row) = true
          row += 1
        }
        Float64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Decimal(precision, scale) =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && decimalFromFloat32(values, row, precision, scale, out)) then
            present(row) = true
          row += 1
        }
        DecimalColumn.of(precision, scale, out, Validity.packed(present), length)
      case _ => nullsOf(to, length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def float64Fill(
      values: Float64Column,
      to: ColumnKind,
      length: Int,
      live: Array[Boolean],
  ): Column =
    to match
      case ColumnKind.Int32 =>
        val out = new Array[Int](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && intFromFloat64(values, row, out)) then present(row) = true
          row += 1
        }
        Int32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Int64 =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && longFromFloat64(values, row, out)) then present(row) = true
          row += 1
        }
        Int64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Float32 =>
        val out = new Array[Float](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            out(row) = values.values(row).toFloat
            present(row) = true
          row += 1
        }
        Float32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Float64 =>
        val out = new Array[Double](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            out(row) = values.values(row)
            present(row) = true
          row += 1
        }
        Float64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Decimal(precision, scale) =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && decimalFromFloat64(values, row, precision, scale, out)) then
            present(row) = true
          row += 1
        }
        DecimalColumn.of(precision, scale, out, Validity.packed(present), length)
      case _ => nullsOf(to, length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def decimalFill(
      values: DecimalColumn,
      to: ColumnKind,
      length: Int,
      live: Array[Boolean],
  ): Column =
    to match
      case ColumnKind.Int32 =>
        val out = new Array[Int](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && intFromDecimal(values, row, out)) then present(row) = true
          row += 1
        }
        Int32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Int64 =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && longFromDecimal(values, row, out)) then present(row) = true
          row += 1
        }
        Int64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Float32 =>
        val out = new Array[Float](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && floatFromDecimal(values, row, out)) then present(row) = true
          row += 1
        }
        Float32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Float64 =>
        val out = new Array[Double](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && doubleFromDecimal(values, row, out)) then present(row) = true
          row += 1
        }
        Float64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Decimal(precision, scale) =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && decimalFromDecimal(values, row, precision, scale, out)) then
            present(row) = true
          row += 1
        }
        DecimalColumn.of(precision, scale, out, Validity.packed(present), length)
      case ColumnKind.Utf8 =>
        val texts = new Array[String](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            texts(row) = WideDecimal.decimalText(values.scale, values.values(row))
          row += 1
        }
        DictUtf8Column.fromIterable(texts)
      case _ => nullsOf(to, length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def boolFill(
      values: BoolColumn,
      to: ColumnKind,
      length: Int,
      live: Array[Boolean],
  ): Column =
    to match
      case ColumnKind.Int32 =>
        val out = new Array[Int](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            out(row) = if values.values(row) != 0 then 1 else 0
            present(row) = true
          row += 1
        }
        Int32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Int64 =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            out(row) = if values.values(row) != 0 then 1L else 0L
            present(row) = true
          row += 1
        }
        Int64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Utf8 =>
        val texts = new Array[String](length)
        var row = 0
        while (row < length) {
          if (live(row)) then texts(row) = (values.values(row) != 0).toString
          row += 1
        }
        DictUtf8Column.fromIterable(texts)
      case _ => nullsOf(to, length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def dateFill(
      values: DateColumn,
      to: ColumnKind,
      length: Int,
      live: Array[Boolean],
  ): Column =
    to match
      case ColumnKind.Date =>
        val out = new Array[Int](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            out(row) = values.values(row)
            present(row) = true
          row += 1
        }
        DateColumn.of(out, Validity.packed(present), length)
      case ColumnKind.Timestamp =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && timestampFromDate(values, row, out)) then present(row) = true
          row += 1
        }
        TimestampColumn.of(out, Validity.packed(present), length)
      case ColumnKind.Utf8 =>
        val texts = new Array[String](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            DateRule.dayText(values.values(row)) match
              case Some(text) => texts(row) = text
              case None => ()
          row += 1
        }
        DictUtf8Column.fromIterable(texts)
      case _ => nullsOf(to, length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def timestampFill(
      values: TimestampColumn,
      to: ColumnKind,
      length: Int,
      live: Array[Boolean],
  ): Column =
    to match
      case ColumnKind.Date =>
        val out = new Array[Int](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            out(row) = DateRule.floorDay(values.values(row))
            present(row) = true
          row += 1
        }
        DateColumn.of(out, Validity.packed(present), length)
      case ColumnKind.Timestamp =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            out(row) = values.values(row)
            present(row) = true
          row += 1
        }
        TimestampColumn.of(out, Validity.packed(present), length)
      case ColumnKind.Utf8 =>
        val texts = new Array[String](length)
        var row = 0
        while (row < length) {
          if (live(row)) then textFromTimestamp(values, row, texts)
          row += 1
        }
        DictUtf8Column.fromIterable(texts)
      case _ => nullsOf(to, length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def timeFill(
      values: TimeColumn,
      to: ColumnKind,
      length: Int,
      live: Array[Boolean],
  ): Column =
    to match
      case ColumnKind.Time =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            out(row) = values.values(row)
            present(row) = true
          row += 1
        }
        TimeColumn.of(out, Validity.packed(present), length)
      case ColumnKind.Utf8 =>
        val texts = new Array[String](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            DateRule.timeText(values.values(row)) match
              case Some(text) => texts(row) = text
              case None => ()
          row += 1
        }
        DictUtf8Column.fromIterable(texts)
      case _ => nullsOf(to, length)

  // -- Typed per-row conversions: write the result and return whether the row is present. ------

  private def intFromInt64(values: Int64Column, row: Int, out: Array[Int]): Boolean =
    if (values.values(row) >= Int.MinValue && values.values(row) <= Int.MaxValue) then
      out(row) = values.values(row).toInt
      true
    else false

  private def intFromFloat32(values: Float32Column, row: Int, out: Array[Int]): Boolean =
    try
      out(row) = roundedInt(values.values(row).toDouble)
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  private def intFromFloat64(values: Float64Column, row: Int, out: Array[Int]): Boolean =
    try
      out(row) = roundedInt(values.values(row))
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  private def intFromDecimal(values: DecimalColumn, row: Int, out: Array[Int]): Boolean =
    try
      out(row) = roundedInt(
        new java.math.BigDecimal(
          java.math.BigInteger.valueOf(values.values(row)),
          values.scale,
        ),
      )
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  private def longFromFloat32(values: Float32Column, row: Int, out: Array[Long]): Boolean =
    try
      out(row) = roundedLong(values.values(row).toDouble)
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  private def longFromFloat64(values: Float64Column, row: Int, out: Array[Long]): Boolean =
    try
      out(row) = roundedLong(values.values(row))
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  private def longFromDecimal(values: DecimalColumn, row: Int, out: Array[Long]): Boolean =
    try
      out(row) = roundedLong(
        new java.math.BigDecimal(
          java.math.BigInteger.valueOf(values.values(row)),
          values.scale,
        ),
      )
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  private def decimalFromInt32(
      values: Int32Column,
      row: Int,
      precision: Int,
      scale: Int,
      out: Array[Long],
  ): Boolean =
    try
      out(row) = DecimalRules.fromLong(values.values(row).toLong, precision, scale)
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  private def decimalFromInt64(
      values: Int64Column,
      row: Int,
      precision: Int,
      scale: Int,
      out: Array[Long],
  ): Boolean =
    try
      out(row) = DecimalRules.fromLong(values.values(row), precision, scale)
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  private def decimalFromFloat32(
      values: Float32Column,
      row: Int,
      precision: Int,
      scale: Int,
      out: Array[Long],
  ): Boolean =
    try
      out(row) = scaledDouble(values.values(row).toDouble, precision, scale)
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  private def decimalFromFloat64(
      values: Float64Column,
      row: Int,
      precision: Int,
      scale: Int,
      out: Array[Long],
  ): Boolean =
    try
      out(row) = scaledDouble(values.values(row), precision, scale)
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  private def decimalFromDecimal(
      values: DecimalColumn,
      row: Int,
      precision: Int,
      scale: Int,
      out: Array[Long],
  ): Boolean =
    try
      out(row) = scaled(
        new java.math.BigDecimal(
          java.math.BigInteger.valueOf(values.values(row)),
          values.scale,
        ),
        precision,
        scale,
      )
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  private def floatFromDecimal(values: DecimalColumn, row: Int, out: Array[Float]): Boolean =
    try
      out(row) = DecimalRules.toDouble(values.values(row), values.scale).toFloat
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  private def doubleFromDecimal(values: DecimalColumn, row: Int, out: Array[Double]): Boolean =
    try
      out(row) = DecimalRules.toDouble(values.values(row), values.scale)
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  private def timestampFromDate(values: DateColumn, row: Int, out: Array[Long]): Boolean =
    val days = values.values(row).toLong
    if (days >= MinSafeDays && days <= MaxSafeDays) then
      out(row) = days * MicrosPerDay
      true
    else false

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def textFromTimestamp(values: TimestampColumn, row: Int, out: Array[String]): Unit =
    DateRule.microsText(values.values(row)) match
      case None => ()
      case Some(text) =>
        val spaced = text.replace("T", " ")
        val dot = spaced.indexOf('.')
        if dot < 0 then out(row) = spaced
        else
          var end = spaced.length
          while end > dot + 1 && spaced.charAt(end - 1) == '0' do end -= 1
          if end == dot then out(row) = spaced.substring(0, dot)
          else out(row) = spaced.substring(0, end)

  private def roundedInt(value: Double): Int =
    new java.math.BigDecimal(value).setScale(0, java.math.RoundingMode.HALF_UP).intValueExact()

  private def roundedInt(value: java.math.BigDecimal): Int =
    value.setScale(0, java.math.RoundingMode.HALF_UP).intValueExact()

  private def roundedLong(value: Double): Long =
    new java.math.BigDecimal(value)
      .setScale(0, java.math.RoundingMode.HALF_UP)
      .longValueExact()

  private def roundedLong(value: java.math.BigDecimal): Long =
    value.setScale(0, java.math.RoundingMode.HALF_UP).longValueExact()

  private def scaledDouble(value: Double, precision: Int, scale: Int): Long =
    if (java.lang.Double.isNaN(value) || java.lang.Double.isInfinite(value)) then
      throw new IllegalArgumentException(s"$value does not fit in a DECIMAL($precision, $scale)")
    else scaled(new java.math.BigDecimal(value), precision, scale)

  private def scaled(exact: java.math.BigDecimal, precision: Int, scale: Int): Long =
    val unscaled =
      exact.setScale(scale, java.math.RoundingMode.HALF_UP).unscaledValue.longValueExact()
    if (DecimalRules.fits(unscaled, precision)) then unscaled
    else
      throw new IllegalArgumentException(s"$exact does not fit in a DECIMAL($precision, $scale)")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def presence(column: Column, length: Int): Array[Boolean] =
    val bits = new Array[Boolean](length)
    var row = 0
    while (row < length) {
      bits(row) = column.isValid(row)
      row += 1
    }
    bits

  private def floatOf(text: String): Float =
    try floatTextOf(text).toFloat
    catch
      case _: NumberFormatException => throw new IllegalArgumentException(s"$text is not a number")

  private def doubleOf(text: String): Double =
    try floatTextOf(text)
    catch
      case _: NumberFormatException => throw new IllegalArgumentException(s"$text is not a number")

  private def floatTextOf(text: String): Double =
    val body = trimmed(text)
    if body.isEmpty then throw new IllegalArgumentException(s"$text is not a number")
    else
      body.toLowerCase(java.util.Locale.ROOT) match
        case "inf" | "+inf" | "infinity" | "+infinity" => Double.PositiveInfinity
        case "-inf" | "-infinity" => Double.NegativeInfinity
        case "nan" => Double.NaN
        case _ => java.lang.Double.parseDouble(WideNumberText.dropUnderscores(body))

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def trimmed(text: String): String =
    var start = 0
    var end = text.length
    while start < end && Character.isWhitespace(text.charAt(start)) do start += 1
    while end > start && Character.isWhitespace(text.charAt(end - 1)) do end -= 1
    if start == 0 && end == text.length then text else text.substring(start, end)

  private def intOf(text: String): Int =
    try whole(text).intValueExact()
    catch
      case _: ArithmeticException =>
        throw new IllegalArgumentException(s"$text does not fit in an INT32")

  private def longOf(text: String): Long =
    try whole(text).longValueExact()
    catch
      case _: ArithmeticException =>
        throw new IllegalArgumentException(s"$text does not fit in an INT64")

  private def whole(text: String): java.math.BigDecimal =
    val body = trimmed(text)
    if body.isEmpty then throw new IllegalArgumentException(s"$text is not a number")
    WideNumberText
      .wholeOf(body)
      .getOrElse(throw new IllegalArgumentException(s"$text is not a number"))

  private val MicrosPerDay = 86_400_000_000L

  // Long range divided by MicrosPerDay, kept one day inside so the product never overflows.
  private val MinSafeDays = -106751990L
  private val MaxSafeDays = 106751990L
