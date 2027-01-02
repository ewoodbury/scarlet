package com.ewoodbury.scarlet.arrow.internal

import com.ewoodbury.scarlet.core.BinaryBytes
import com.ewoodbury.scarlet.core.internal.{Utf8Codes, WideInput}

/**
 * Decodes one `RecordBatch` against a flat schema into `WideInput` columns. Nested fields are
 * refused by name; dictionaries are decoded once and kept as codes. All buffer reads are
 * bounds-checked against the batch body.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Recursion"))
private[arrow] object ArrowBatchDecode:

  def decode(
      fields: Vector[ArrowField],
      dictionaries: Map[Long, Decoded],
      batch: RecordBatch,
      body: Array[Byte],
  ): Vector[WideInput] =
    val cursor = new Cursor(batch, body)
    fields.map { field =>
      field.typ match
        case ArrowType.ListType | ArrowType.LargeListType | ArrowType.StructType =>
          throw new ArrowRefused(
            s"Arrow type ${field.typ.label} for column ${field.name} is not supported",
          )
        case ArrowType.Unsupported(label) =>
          throw new ArrowRefused(s"Arrow type $label for column ${field.name} is not supported")
        case _ => decodeField(cursor, field, dictionaries)
    }

  /** A decoded dictionary: one typed value per entry, decoded without its own dictionary. */
  private[arrow] sealed trait Decoded:
    def length: Int
    def cell(row: Int): com.ewoodbury.scarlet.core.Cell

  private[arrow] final case class IntDecoded(values: Array[Int], present: Array[Boolean])
      extends Decoded:
    def length: Int = values.length
    def cell(row: Int): com.ewoodbury.scarlet.core.Cell =
      if present(row) then com.ewoodbury.scarlet.core.Cell.Int32(values(row))
      else com.ewoodbury.scarlet.core.Cell.Null
  private[arrow] final case class LongDecoded(values: Array[Long], present: Array[Boolean])
      extends Decoded:
    def length: Int = values.length
    def cell(row: Int): com.ewoodbury.scarlet.core.Cell =
      if present(row) then com.ewoodbury.scarlet.core.Cell.Int64(values(row))
      else com.ewoodbury.scarlet.core.Cell.Null
  private[arrow] final case class StringDecoded(values: Array[String], present: Array[Boolean])
      extends Decoded:
    def length: Int = values.length
    def cell(row: Int): com.ewoodbury.scarlet.core.Cell =
      if present(row) then com.ewoodbury.scarlet.core.Cell.Utf8(values(row))
      else com.ewoodbury.scarlet.core.Cell.Null
  private[arrow] final case class BoolDecoded(values: Array[Boolean], present: Array[Boolean])
      extends Decoded:
    def length: Int = values.length
    def cell(row: Int): com.ewoodbury.scarlet.core.Cell =
      if present(row) then com.ewoodbury.scarlet.core.Cell.Bool(values(row))
      else com.ewoodbury.scarlet.core.Cell.Null
  private[arrow] final case class FloatDecoded(values: Array[Float], present: Array[Boolean])
      extends Decoded:
    def length: Int = values.length
    def cell(row: Int): com.ewoodbury.scarlet.core.Cell =
      if present(row) then com.ewoodbury.scarlet.core.Cell.Float32(values(row))
      else com.ewoodbury.scarlet.core.Cell.Null
  private[arrow] final case class DoubleDecoded(values: Array[Double], present: Array[Boolean])
      extends Decoded:
    def length: Int = values.length
    def cell(row: Int): com.ewoodbury.scarlet.core.Cell =
      if present(row) then com.ewoodbury.scarlet.core.Cell.Float64(values(row))
      else com.ewoodbury.scarlet.core.Cell.Null

  /** Advances through a batch's buffers in schema order. */
  private final class Cursor(batch: RecordBatch, body: Array[Byte]):
    val length: Int = batch.length
    private var index = 0

    def next(): Array[Byte] =
      if index >= batch.buffers.length then
        throw new ArrowFailure(s"RecordBatch ran out of buffers at buffer $index")
      val bytes = batch.bufferBytes(index, body)
      index += 1
      bytes

    def remaining: Int = batch.buffers.length - index

  private def validity(cursor: Cursor, length: Int, nullable: Boolean): Array[Boolean] =
    if !nullable then Array.fill(length)(true)
    else
      val bytes = cursor.next()
      val present = new Array[Boolean](length)
      var row = 0
      while row < length do
        val byteAt = row >>> 3
        if byteAt >= bytes.length then
          throw new ArrowFailure("validity bitmap shorter than the batch length")
        present(row) = (bytes(byteAt) & (1 << (row & 7))) != 0
        row += 1
      present

  private def need(bytes: Array[Byte], count: Int, what: String): Unit =
    if bytes.length < count then
      throw new ArrowFailure(s"$what buffer is ${bytes.length} bytes, expected at least $count")

  private def ints(bytes: Array[Byte], length: Int): Array[Int] =
    need(bytes, length * 4, "int32")
    val out = new Array[Int](length)
    var row = 0
    while row < length do
      out(row) = (bytes(row * 4) & 0xff) | ((bytes(row * 4 + 1) & 0xff) << 8) |
        ((bytes(row * 4 + 2) & 0xff) << 16) | ((bytes(row * 4 + 3) & 0xff) << 24)
      row += 1
    out

  private def longs(bytes: Array[Byte], length: Int): Array[Long] =
    need(bytes, length * 8, "int64")
    val out = new Array[Long](length)
    var row = 0
    while row < length do
      var value = 0L
      var shift = 0
      var at = row * 8
      while shift < 64 do
        value |= (bytes(at).toLong & 0xffL) << shift
        at += 1
        shift += 8
      out(row) = value
      row += 1
    out

  private def floats(bytes: Array[Byte], length: Int): Array[Float] =
    need(bytes, length * 4, "float32")
    val out = new Array[Float](length)
    var row = 0
    while row < length do
      out(row) = java.lang.Float.intBitsToFloat(readInt(bytes, row * 4))
      row += 1
    out

  private def readInt(bytes: Array[Byte], at: Int): Int =
    (bytes(at) & 0xff) | ((bytes(at + 1) & 0xff) << 8) | ((bytes(at + 2) & 0xff) << 16) |
      ((bytes(at + 3) & 0xff) << 24)

  private def doubles(bytes: Array[Byte], length: Int): Array[Double] =
    need(bytes, length * 8, "float64")
    val out = new Array[Double](length)
    var row = 0
    while row < length do
      var bits = 0L
      var shift = 0
      var at = row * 8
      while shift < 64 do
        bits |= (bytes(at).toLong & 0xffL) << shift
        at += 1
        shift += 8
      out(row) = java.lang.Double.longBitsToDouble(bits)
      row += 1
    out

  private def bits(bytes: Array[Byte], length: Int): Array[Boolean] =
    need(bytes, (length + 7) / 8, "bits")
    val out = new Array[Boolean](length)
    var row = 0
    while row < length do
      out(row) = (bytes(row >>> 3) & (1 << (row & 7))) != 0
      row += 1
    out

  private def offsets(bytes: Array[Byte], length: Int, wide: Boolean): Array[Long] =
    val count = length + 1
    val out = new Array[Long](count)
    if wide then
      need(bytes, count * 8, "large offsets")
      var row = 0
      while row < count do
        var value = 0L
        var shift = 0
        var at = row * 8
        while shift < 64 do
          value |= (bytes(at).toLong & 0xffL) << shift
          at += 1
          shift += 8
        out(row) = value
        row += 1
    else
      need(bytes, count * 4, "offsets")
      var row = 0
      while row < count do
        out(row) = readInt(bytes, row * 4).toLong
        row += 1
    out

  private def stringsFrom(offsets: Array[Long], bytes: Array[Byte], length: Int): Array[String] =
    val out = new Array[String](length)
    var row = 0
    while row < length do
      val from = offsets(row)
      val until = offsets(row + 1)
      if from < 0 || until < from || until > bytes.length then
        throw new ArrowFailure(
          s"string offsets $from..$until out of bounds for ${bytes.length} bytes",
        )
      out(row) = new String(
        bytes,
        from.toInt,
        (until - from).toInt,
        java.nio.charset.StandardCharsets.UTF_8,
      )
      row += 1
    out

  private def binariesFrom(
      offsets: Array[Long],
      bytes: Array[Byte],
      length: Int,
  ): Array[BinaryBytes] =
    val out = new Array[BinaryBytes](length)
    var row = 0
    while row < length do
      val from = offsets(row)
      val until = offsets(row + 1)
      if from < 0 || until < from || until > bytes.length then
        throw new ArrowFailure(
          s"binary offsets $from..$until out of bounds for ${bytes.length} bytes",
        )
      out(row) = BinaryBytes(java.util.Arrays.copyOfRange(bytes, from.toInt, until.toInt))
      row += 1
    out

  private def scale(values: Array[Long], factor: Long): Array[Long] =
    val out = new Array[Long](values.length)
    var row = 0
    while row < values.length do
      if values(row) > Long.MaxValue / factor || values(row) < Long.MinValue / factor then
        throw new ArrowFailure("timestamp scale overflows 64-bit microseconds")
      out(row) = values(row) * factor
      row += 1
    out

  private def decodeField(
      cursor: Cursor,
      field: ArrowField,
      dictionaries: Map[Long, Decoded],
  ): WideInput =
    val length = cursor.length
    field.dictionary match
      case Some(dict) => decodeDictionary(cursor, field, dict, length, dictionaries)
      case None => decodePlain(cursor, field, length)

  private def decodeDictionary(
      cursor: Cursor,
      field: ArrowField,
      dict: DictionaryEncoding,
      length: Int,
      dictionaries: Map[Long, Decoded],
  ): WideInput =
    val present = validity(cursor, length, field.nullable)
    val entry = dictionaries.getOrElse(
      dict.id,
      throw new ArrowFailure(s"Arrow dictionary ${dict.id} for column ${field.name} was not seen"),
    )
    val indexBytes = cursor.next()
    val codes = new Array[Int](length)
    dict.indexBitWidth match
      case 32 =>
        val values = ints(indexBytes, length)
        var row = 0
        while row < length do
          if present(row) then
            if values(row) < 0 || values(row) >= entry.length then
              throw new ArrowFailure(
                s"dictionary code ${values(row)} out of range for ${entry.length} entries",
              )
            codes(row) = values(row)
          row += 1
      case 64 =>
        val values = longs(indexBytes, length)
        var row = 0
        while row < length do
          if present(row) then
            if values(row) < 0 || values(row) >= entry.length then
              throw new ArrowFailure(
                s"dictionary code ${values(row)} out of range for ${entry.length} entries",
              )
            codes(row) = values(row).toInt
          row += 1
      case other =>
        throw new ArrowRefused(
          s"dictionary index bit width $other for column ${field.name} is not supported",
        )
    field.typ match
      case ArrowType.Utf8 | ArrowType.LargeUtf8 =>
        val dictionary = entry match
          case StringDecoded(values, _) => values
          case _ => throw new ArrowFailure(s"dictionary ${dict.id} entries are not Utf8")
        WideInput.codedText(
          field.name,
          new Utf8Codes(codes, dictionary),
          Array.empty[String],
          present,
          present.forall(identity),
        )
      case other =>
        throw new ArrowRefused(
          s"dictionary-encoded ${other.label} for column ${field.name} is not supported",
        )

  private def decodePlain(cursor: Cursor, field: ArrowField, length: Int): WideInput =
    val present = validity(cursor, length, field.nullable)
    field.typ match
      case ArrowType.Int(32, true) =>
        WideInput.ownedNullableInts(field.name, ints(cursor.next(), length), present)
      case ArrowType.Int(64, true) =>
        WideInput.ownedNullableLongs(field.name, longs(cursor.next(), length), present)
      case ArrowType.Int(width, signed) =>
        throw new ArrowRefused(
          s"Arrow Int($width, signed=$signed) for column ${field.name} is not supported",
        )
      case ArrowType.FloatingPoint(1) =>
        WideInput.ownedNullableFloats(field.name, floats(cursor.next(), length), present)
      case ArrowType.FloatingPoint(2) =>
        WideInput.ownedNullableDoubles(field.name, doubles(cursor.next(), length), present)
      case ArrowType.FloatingPoint(precision) =>
        throw new ArrowRefused(
          s"Arrow FloatingPoint($precision) for column ${field.name} is not supported",
        )
      case ArrowType.Bool =>
        WideInput.ownedNullableBools(field.name, bits(cursor.next(), length), present)
      case ArrowType.Utf8 =>
        val offs = offsets(cursor.next(), length, wide = false)
        WideInput.ownedNullableStrings(
          field.name,
          stringsFrom(offs, cursor.next(), length),
          present,
        )
      case ArrowType.LargeUtf8 =>
        val offs = offsets(cursor.next(), length, wide = true)
        WideInput.ownedNullableStrings(
          field.name,
          stringsFrom(offs, cursor.next(), length),
          present,
        )
      case ArrowType.Binary =>
        val offs = offsets(cursor.next(), length, wide = false)
        WideInput.ownedNullableBinaries(
          field.name,
          binariesFrom(offs, cursor.next(), length),
          present,
        )
      case ArrowType.LargeBinary =>
        val offs = offsets(cursor.next(), length, wide = true)
        WideInput.ownedNullableBinaries(
          field.name,
          binariesFrom(offs, cursor.next(), length),
          present,
        )
      case ArrowType.Date(0) =>
        WideInput.ownedNullableDates(field.name, ints(cursor.next(), length), present)
      case ArrowType.Date(1) =>
        val millis = longs(cursor.next(), length)
        val days = new Array[Int](length)
        var row = 0
        while row < length do
          if millis(row) % 86_400_000L != 0L then
            throw new ArrowFailure(
              s"Date64 value ${millis(row)} for column ${field.name} is not a whole day",
            )
          days(row) = (millis(row) / 86_400_000L).toInt
          row += 1
        WideInput.ownedNullableDates(field.name, days, present)
      case ArrowType.Date(unit) =>
        throw new ArrowRefused(s"Arrow Date($unit) for column ${field.name} is not supported")
      case ArrowType.Timestamp(unit, zone) =>
        zone match
          case Some(_) =>
            throw new ArrowRefused(
              s"Arrow timestamp with zone for column ${field.name} is not supported",
            )
          case None =>
            val factor = TimeUnit
              .scale(unit)
              .getOrElse(
                throw new ArrowRefused(
                  s"Arrow Timestamp(${TimeUnit.label(unit)}) for column ${field.name} is not supported",
                ),
              )
            if unit == 2 then
              WideInput.ownedNullableTimestamps(field.name, longs(cursor.next(), length), present)
            else
              WideInput.ownedNullableTimestamps(
                field.name,
                scale(longs(cursor.next(), length), factor),
                present,
              )
      case ArrowType.Time(unit, 32) =>
        val factor = TimeUnit
          .scale(unit)
          .getOrElse(
            throw new ArrowRefused(
              s"Arrow Time32(${TimeUnit.label(unit)}) for column ${field.name} is not supported",
            ),
          )
        val seconds = ints(cursor.next(), length).map(_.toLong)
        WideInput.ownedNullableTimes(field.name, scale(seconds, factor), present)
      case ArrowType.Time(unit, 64) =>
        val factor = TimeUnit
          .scale(unit)
          .getOrElse(
            throw new ArrowRefused(
              s"Arrow Time64(${TimeUnit.label(unit)}) for column ${field.name} is not supported",
            ),
          )
        WideInput.ownedNullableTimes(
          field.name,
          scale(longs(cursor.next(), length), factor),
          present,
        )
      case ArrowType.Time(unit, width) =>
        throw new ArrowRefused(
          s"Arrow Time($width, ${TimeUnit.label(unit)}) for column ${field.name} is not supported",
        )
      case ArrowType.Decimal(precision, scale, 128) if precision <= 18 =>
        val raw = cursor.next()
        need(raw, length * 16, "decimal128")
        val values = new Array[Long](length)
        var row = 0
        while row < length do
          var low = 0L
          var high = 0L
          var shift = 0
          var at = row * 16
          while shift < 64 do
            low |= (raw(at).toLong & 0xffL) << shift
            at += 1
            shift += 8
          shift = 0
          while shift < 64 do
            high |= (raw(at).toLong & 0xffL) << shift
            at += 1
            shift += 8
          if high != 0L && high != -1L then
            throw new ArrowFailure(
              s"Decimal128 value for column ${field.name} does not fit in 64 bits",
            )
          values(row) = low
          row += 1
        WideInput.ownedNullableDecimals(field.name, precision, scale, values, present)
      case ArrowType.Decimal(precision, scale, bitWidth) =>
        throw new ArrowRefused(
          s"Arrow Decimal$bitWidth($precision,$scale) for column ${field.name} is not supported",
        )
      case ArrowType.FixedSizeBinary(16) =>
        val raw = cursor.next()
        need(raw, length * 16, "fixed-size binary")
        val msbs = new Array[Long](length)
        val lssbs = new Array[Long](length)
        var row = 0
        while row < length do
          var msb = 0L
          var lsb = 0L
          var shift = 0
          var at = row * 16
          while shift < 64 do
            msb |= (raw(at).toLong & 0xffL) << shift
            at += 1
            shift += 8
          shift = 0
          while shift < 64 do
            lsb |= (raw(at).toLong & 0xffL) << shift
            at += 1
            shift += 8
          msbs(row) = msb
          lssbs(row) = lsb
          row += 1
        WideInput.ownedNullableUuids(field.name, msbs, lssbs, present)
      case ArrowType.FixedSizeBinary(width) =>
        throw new ArrowRefused(
          s"Arrow FixedSizeBinary($width) for column ${field.name} is not supported",
        )
      case ArrowType.Duration(unit) =>
        throw new ArrowRefused(
          s"Arrow Duration(${TimeUnit.label(unit)}) for column ${field.name} is not supported",
        )
      case ArrowType.ListType | ArrowType.LargeListType | ArrowType.StructType =>
        throw new ArrowRefused(
          s"Arrow type ${field.typ.label} for column ${field.name} is not supported",
        )
      case ArrowType.Null =>
        val _ = cursor.next()
        WideInput.ownedNullableStrings(field.name, Array.fill(length)(""), present)
      case ArrowType.Unsupported(label) =>
        throw new ArrowRefused(s"Arrow type $label for column ${field.name} is not supported")

  /** Decodes a dictionary batch: one field, no dictionary of its own. */
  def decodeDictionaryEntries(
      field: ArrowField,
      batch: RecordBatch,
      body: Array[Byte],
  ): Decoded =
    val cursor = new Cursor(batch, body)
    val length = batch.length
    val present = validity(cursor, length, field.nullable)
    field.typ match
      case ArrowType.Utf8 =>
        val offs = offsets(cursor.next(), length, wide = false)
        StringDecoded(stringsFrom(offs, cursor.next(), length), present)
      case ArrowType.Int(32, true) => IntDecoded(ints(cursor.next(), length), present)
      case ArrowType.Int(64, true) => LongDecoded(longs(cursor.next(), length), present)
      case ArrowType.Bool => BoolDecoded(bits(cursor.next(), length), present)
      case ArrowType.FloatingPoint(1) => FloatDecoded(floats(cursor.next(), length), present)
      case ArrowType.FloatingPoint(2) => DoubleDecoded(doubles(cursor.next(), length), present)
      case other =>
        throw new ArrowRefused(s"dictionary value type ${other.label} is not supported")
