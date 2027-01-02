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
    (to, column) match
      case (target: ColumnKind.List, texts: DictUtf8Column) =>
        WideListCast.fromText(texts, target, tryCast = true, length)
      case (target: ColumnKind.List, nested: NestedColumn) =>
        WideListCast.mapList(nested, target, tryCast = true, length)
      case (target: ColumnKind.List, _) => nullsOf(target, length)
      case (ColumnKind.Utf8, nested: NestedColumn) =>
        nested.kind match
          case _: ColumnKind.List => WideListCast.toText(nested, length)
          case other =>
            throw new IllegalArgumentException(s"cannot cast ${other.label} to varchar")
      case (ColumnKind.Binary, values: BinaryColumn) => values
      case (ColumnKind.Binary, _) =>
        throw new IllegalArgumentException(s"cannot cast ${column.logicalType} to binary")
      case (ColumnKind.Uuid, values: UuidColumn) => values
      case (ColumnKind.Uuid, _) =>
        throw new IllegalArgumentException(s"cannot cast ${column.logicalType} to uuid")
      case _ => fill(column, to, length)

  /** The nine convertible targets, with the column type matched once per batch. */
  private def fill(column: Column, to: ColumnKind, length: Int): Column =
    val live = WideTryCastSources.presence(column, length)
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
      case ColumnKind.Bool =>
        BoolColumn.of(new Array[Byte](length), Validity.packed(absent), length)
      case list: ColumnKind.List =>
        NestedColumn.absent(list, Validity.packed(absent), length)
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
        val values = new Array[Int](texts.texts.length)
        val ok = new Array[Boolean](texts.texts.length)
        var entry = 0
        while (entry < texts.texts.length) {
          try
            values(entry) = WideTryCastSources.intOf(texts.texts(entry))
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
        val values = new Array[Long](texts.texts.length)
        val ok = new Array[Boolean](texts.texts.length)
        var entry = 0
        while (entry < texts.texts.length) {
          try
            values(entry) = WideTryCastSources.longOf(texts.texts(entry))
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
        val values = new Array[Float](texts.texts.length)
        val ok = new Array[Boolean](texts.texts.length)
        var entry = 0
        while (entry < texts.texts.length) {
          try
            values(entry) = WideTryCastSources.floatOf(texts.texts(entry))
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
        val values = new Array[Double](texts.texts.length)
        val ok = new Array[Boolean](texts.texts.length)
        var entry = 0
        while (entry < texts.texts.length) {
          try
            values(entry) = WideTryCastSources.doubleOf(texts.texts(entry))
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
        val values = new Array[Long](texts.texts.length)
        val ok = new Array[Boolean](texts.texts.length)
        var entry = 0
        while (entry < texts.texts.length) {
          val body = WideTryCastSources.trimmed(texts.texts(entry))
          WideNumberText.decimalOf(body) match
            case Some(value) =>
              try
                values(entry) = WideTryCastSources.scaled(value, precision, scale)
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
          if (live(row)) then values(row) = texts.texts(texts.codes(row))
          row += 1
        }
        // Null slots are absent, as in `cast`. DictUtf8Column.fromIterable takes null entries.
        DictUtf8Column.fromIterable(values)
      case ColumnKind.Date =>
        val values = new Array[Int](texts.texts.length)
        val ok = new Array[Boolean](texts.texts.length)
        var entry = 0
        while (entry < texts.texts.length) {
          DateRule.parseDateText(texts.texts(entry)) match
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
        val values = new Array[Long](texts.texts.length)
        val ok = new Array[Boolean](texts.texts.length)
        var entry = 0
        while (entry < texts.texts.length) {
          val text = texts.texts(entry)
          DateRule.parseMicros(text) match
            case Some(micros) =>
              values(entry) = micros
              ok(entry) = true
            case None =>
              DateRule.parseDay(text) match
                case Some(days) =>
                  values(entry) = days.toLong * WideTryCastSources.MicrosPerDay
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
        val values = new Array[Long](texts.texts.length)
        val ok = new Array[Boolean](texts.texts.length)
        var entry = 0
        while (entry < texts.texts.length) {
          DateRule.parseTime(texts.texts(entry)) match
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
      case ColumnKind.Bool =>
        val values = new Array[Byte](texts.dictionary.length)
        val ok = new Array[Boolean](texts.dictionary.length)
        var entry = 0
        while (entry < texts.dictionary.length) {
          BoolText.parse(texts.dictionary(entry)).foreach { value =>
            values(entry) = if value then 1 else 0
            ok(entry) = true
          }
          entry += 1
        }
        val out = new Array[Byte](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && ok(texts.codes(row))) then
            out(row) = values(texts.codes(row))
            present(row) = true
          row += 1
        }
        BoolColumn.of(out, Validity.packed(present), length)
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
          if (live(row) && WideTryCastSources.decimalFromInt32(values, row, precision, scale, out))
          then present(row) = true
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
          if (live(row) && WideTryCastSources.intFromInt64(values, row, out)) then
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
          if (live(row) && WideTryCastSources.decimalFromInt64(values, row, precision, scale, out))
          then present(row) = true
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
          if (live(row) && WideTryCastSources.intFromFloat32(values, row, out)) then
            present(row) = true
          row += 1
        }
        Int32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Int64 =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && WideTryCastSources.longFromFloat32(values, row, out)) then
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
          if (
              live(row) && WideTryCastSources.decimalFromFloat32(
                values,
                row,
                precision,
                scale,
                out,
              )
            )
          then present(row) = true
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
          if (live(row) && WideTryCastSources.intFromFloat64(values, row, out)) then
            present(row) = true
          row += 1
        }
        Int32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Int64 =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && WideTryCastSources.longFromFloat64(values, row, out)) then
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
          if (
              live(row) && WideTryCastSources.decimalFromFloat64(
                values,
                row,
                precision,
                scale,
                out,
              )
            )
          then present(row) = true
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
          if (live(row) && WideTryCastSources.intFromDecimal(values, row, out)) then
            present(row) = true
          row += 1
        }
        Int32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Int64 =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && WideTryCastSources.longFromDecimal(values, row, out)) then
            present(row) = true
          row += 1
        }
        Int64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Float32 =>
        val out = new Array[Float](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && WideTryCastSources.floatFromDecimal(values, row, out)) then
            present(row) = true
          row += 1
        }
        Float32Column.of(out, Validity.packed(present), length)
      case ColumnKind.Float64 =>
        val out = new Array[Double](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row) && WideTryCastSources.doubleFromDecimal(values, row, out)) then
            present(row) = true
          row += 1
        }
        Float64Column.of(out, Validity.packed(present), length)
      case ColumnKind.Decimal(precision, scale) =>
        val out = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (
              live(row) && WideTryCastSources.decimalFromDecimal(
                values,
                row,
                precision,
                scale,
                out,
              )
            )
          then present(row) = true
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
      case ColumnKind.Bool =>
        val out = new Array[Byte](length)
        val present = new Array[Boolean](length)
        var row = 0
        while (row < length) {
          if (live(row)) then
            out(row) = values.values(row)
            present(row) = true
          row += 1
        }
        BoolColumn.of(out, Validity.packed(present), length)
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
          if (live(row) && WideTryCastSources.timestampFromDate(values, row, out)) then
            present(row) = true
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
          if (live(row)) then WideTryCastSources.textFromTimestamp(values, row, texts)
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
