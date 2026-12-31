package com.ewoodbury.scarlet.io.internal

import java.nio.charset.StandardCharsets

import com.ewoodbury.scarlet.core.internal.{ScarletFailure, TextBytes, UnsupportedColumn}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Turns one CSV field's bytes into a builder call. An empty field is a null for every kind, except
 * that a quoted empty field beside a Binary column is the empty byte array (the canonical base64
 * text of no bytes is empty, and the writer quotes it so it stays distinct from null). A present
 * field must parse strictly, and a parse failure names the line and the column. The field buffer
 * is reused across fields, so a converter must consume the span before returning.
 */
private[io] trait FieldConverter:
  def convert(bytes: Array[Byte], length: Int, line: Int, quoted: Boolean): Unit

/** A column the projection does not read: fields are scanned past, nothing is built. */
private[io] object SkipConverter extends FieldConverter:
  def convert(bytes: Array[Byte], length: Int, line: Int, quoted: Boolean): Unit = ()

private[io] object FieldConverter:

  /**
   * One builder and the converter that feeds it, for one schema column. Building them together
   * keeps each converter bound to its own builder kind without a cast.
   */
  def projected(field: ColumnField): (ColumnBuilder, FieldConverter) =
    field.kind match
      case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
      case kind: ColumnKind.Nested => UnsupportedColumn.nested(kind)
      case ColumnKind.Int32 =>
        val builder = new Int32Builder(field)
        (
          builder,
          of(
            builder,
            (bytes, from, until) => builder.add(NumberCodecs.int32(bytes, from, until)),
          ),
        )
      case ColumnKind.Int64 =>
        val builder = new Int64Builder(field)
        (
          builder,
          of(
            builder,
            (bytes, from, until) => builder.add(NumberCodecs.int64(bytes, from, until)),
          ),
        )
      case ColumnKind.Float64 =>
        val builder = new Float64Builder(field)
        (
          builder,
          of(
            builder,
            (bytes, from, until) =>
              requireShape(bytes, from, until)
              builder.add(NumberCodecs.double(bytes, from, until)),
          ),
        )
      case ColumnKind.Float32 =>
        val builder = new Float32Builder(field)
        (
          builder,
          of(
            builder,
            (bytes, from, until) =>
              requireShape(bytes, from, until)
              builder.add(NumberCodecs.float(bytes, from, until)),
          ),
        )
      case ColumnKind.Bool =>
        val builder = new BoolBuilder(field)
        (
          builder,
          of(
            builder,
            (bytes, from, until) => builder.add(FieldText.bool(bytes, from, until)),
          ),
        )
      case ColumnKind.Utf8 =>
        val builder = new Utf8Builder(field)
        (
          builder,
          of(
            builder,
            (bytes, from, until) =>
              if !TextBytes.wellFormed(bytes, from, until) then
                throw new IllegalArgumentException("invalid UTF-8")
              builder.add(new String(bytes, from, until, StandardCharsets.UTF_8)),
          ),
        )
      case ColumnKind.Decimal(precision, scale) =>
        val builder = new DecimalBuilder(field, precision, scale)
        (
          builder,
          of(
            builder,
            (bytes, from, until) =>
              builder.add(NumberCodecs.decimal(bytes, from, until, precision, scale)),
          ),
        )
      case ColumnKind.Date =>
        val builder = new DateBuilder(field)
        (
          builder,
          of(
            builder,
            (bytes, from, until) => builder.add(FieldText.day(bytes, from, until)),
          ),
        )
      case ColumnKind.Timestamp =>
        val builder = new TimestampBuilder(field)
        (
          builder,
          of(
            builder,
            (bytes, from, until) => builder.add(FieldText.micros(bytes, from, until)),
          ),
        )
      case ColumnKind.Time =>
        val builder = new TimeBuilder(field)
        (
          builder,
          of(
            builder,
            (bytes, from, until) => builder.add(FieldText.time(bytes, from, until)),
          ),
        )
      case ColumnKind.Binary =>
        val builder = new BinaryBuilder(field)
        (
          builder,
          of(
            builder,
            (bytes, from, until) => builder.add(BinaryCodec.decode(bytes, from, until)),
            quotedEmptyPresent = true,
          ),
        )
      case ColumnKind.Uuid =>
        val builder = new UuidBuilder(field)
        (
          builder,
          of(
            builder,
            (bytes, from, until) =>
              val (msb, lsb) = FieldText.uuid(bytes, from, until)
              builder.add(msb, lsb),
          ),
        )

  private def of(
      builder: ColumnBuilder,
      addPresent: (Array[Byte], Int, Int) => Unit,
      quotedEmptyPresent: Boolean = false,
  ): FieldConverter =
    new FieldConverterImpl(builder, addPresent, quotedEmptyPresent)

  private def requireShape(
      bytes: Array[Byte],
      from: Int,
      until: Int,
  ): Unit =
    if !NumberCodecs.numberShape(bytes, from, until) then throw ScarletFailure.user("not a number")

  private final class FieldConverterImpl(
      builder: ColumnBuilder,
      addPresent: (Array[Byte], Int, Int) => Unit,
      quotedEmptyPresent: Boolean,
  ) extends FieldConverter:
    def convert(bytes: Array[Byte], length: Int, line: Int, quoted: Boolean): Unit =
      if length == 0 then
        if quoted && quotedEmptyPresent then addPresent(bytes, 0, 0) else builder.addAbsent()
      else
        try addPresent(bytes, 0, length)
        catch
          case error: IllegalArgumentException =>
            throw ScarletFailure.user(
              s"line $line, column ${builder.field.name}: ${preview(bytes, length)}: " +
                error.getMessage,
              error,
            )

  /** The offending text, capped so one huge field cannot bury the message. */
  private def preview(bytes: Array[Byte], length: Int): String =
    val shown = math.min(length, 64)
    val text = new String(bytes, 0, shown, StandardCharsets.UTF_8)
    if length <= shown then s"'$text'" else s"'$text...'"
