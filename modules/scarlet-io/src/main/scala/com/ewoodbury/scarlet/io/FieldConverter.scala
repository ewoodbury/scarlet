package com.ewoodbury.scarlet.io

import java.nio.charset.StandardCharsets

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, UuidRule}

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
      case ColumnKind.Int32 =>
        val builder = new Int32Builder(field)
        (
          builder,
          of(
            field.name,
            () => builder.addAbsent(),
            (bytes, from, until) => builder.add(NumberCodecs.int32(bytes, from, until)),
          ),
        )
      case ColumnKind.Int64 =>
        val builder = new Int64Builder(field)
        (
          builder,
          of(
            field.name,
            () => builder.addAbsent(),
            (bytes, from, until) => builder.add(NumberCodecs.int64(bytes, from, until)),
          ),
        )
      case ColumnKind.Float64 =>
        val builder = new Float64Builder(field)
        (
          builder,
          of(
            field.name,
            () => builder.addAbsent(),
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
            field.name,
            () => builder.addAbsent(),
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
            field.name,
            () => builder.addAbsent(),
            (bytes, from, until) =>
              new String(bytes, from, until, StandardCharsets.UTF_8) match
                case "true" => builder.add(true)
                case "false" => builder.add(false)
                case other => throw new IllegalArgumentException(s"'$other' is not true or false"),
          ),
        )
      case ColumnKind.Utf8 =>
        val builder = new Utf8Builder(field)
        (
          builder,
          of(
            field.name,
            () => builder.addAbsent(),
            (bytes, from, until) =>
              builder.add(new String(bytes, from, until, StandardCharsets.UTF_8)),
          ),
        )
      case ColumnKind.Decimal(precision, scale) =>
        val builder = new DecimalBuilder(field, precision, scale)
        (
          builder,
          of(
            field.name,
            () => builder.addAbsent(),
            (bytes, from, until) =>
              builder.add(NumberCodecs.decimal(bytes, from, until, precision, scale)),
          ),
        )
      case ColumnKind.Date =>
        val builder = new DateBuilder(field)
        (
          builder,
          of(
            field.name,
            () => builder.addAbsent(),
            (bytes, from, until) =>
              builder.add(
                TemporalCodec.day(new String(bytes, from, until, StandardCharsets.UTF_8)),
              ),
          ),
        )
      case ColumnKind.Timestamp =>
        val builder = new TimestampBuilder(field)
        (
          builder,
          of(
            field.name,
            () => builder.addAbsent(),
            (bytes, from, until) =>
              builder.add(
                TemporalCodec.micros(new String(bytes, from, until, StandardCharsets.UTF_8)),
              ),
          ),
        )
      case ColumnKind.Time =>
        val builder = new TimeBuilder(field)
        (
          builder,
          of(
            field.name,
            () => builder.addAbsent(),
            (bytes, from, until) =>
              builder.add(
                TemporalCodec.time(new String(bytes, from, until, StandardCharsets.UTF_8)),
              ),
          ),
        )
      case ColumnKind.Binary =>
        val builder = new BinaryBuilder(field)
        (
          builder,
          of(
            field.name,
            () => builder.addAbsent(),
            (bytes, from, until) => builder.add(BinaryCodec.decode(bytes, from, until)),
            quotedEmptyPresent = true,
          ),
        )
      case ColumnKind.Uuid =>
        val builder = new UuidBuilder(field)
        (
          builder,
          of(
            field.name,
            () => builder.addAbsent(),
            (bytes, from, until) =>
              val (msb, lsb) =
                UuidRule.parse(new String(bytes, from, until, StandardCharsets.UTF_8))
              builder.add(msb, lsb),
          ),
        )

  private def of(
      name: String,
      addAbsent: () => Unit,
      addPresent: (Array[Byte], Int, Int) => Unit,
      quotedEmptyPresent: Boolean = false,
  ): FieldConverter =
    new FieldConverterImpl(name, addAbsent, addPresent, quotedEmptyPresent)

  private def requireShape(
      bytes: Array[Byte],
      from: Int,
      until: Int,
  ): Unit =
    if !NumberCodecs.numberShape(bytes, from, until) then
      throw new IllegalArgumentException("not a number")

  private final class FieldConverterImpl(
      name: String,
      addAbsent: () => Unit,
      addPresent: (Array[Byte], Int, Int) => Unit,
      quotedEmptyPresent: Boolean,
  ) extends FieldConverter:
    def convert(bytes: Array[Byte], length: Int, line: Int, quoted: Boolean): Unit =
      if length == 0 then
        if quoted && quotedEmptyPresent then addPresent(bytes, 0, 0) else addAbsent()
      else
        try addPresent(bytes, 0, length)
        catch
          case error: IllegalArgumentException =>
            throw new IllegalArgumentException(
              s"line $line, column $name: ${preview(bytes, length)}: ${error.getMessage}",
              error,
            )

  /** The offending text, capped so one huge field cannot bury the message. */
  private def preview(bytes: Array[Byte], length: Int): String =
    val shown = math.min(length, 64)
    val text = new String(bytes, 0, shown, StandardCharsets.UTF_8)
    if length <= shown then s"'$text'" else s"'$text...'"
