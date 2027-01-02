package com.ewoodbury.scarlet.parquet.internal

import java.io.ByteArrayOutputStream

import com.ewoodbury.scarlet.core.internal.ScarletFailure

/** How a file stores a column whose values become `Int64` numbers or micros before any decode. */
private[parquet] enum StoredForm(val physical: Int):
  /** As the physical type of the leaf says. */
  case AsIs extends StoredForm(-1)

  /** Nanoseconds of the day and a Julian day, in 12 bytes. */
  case Int96 extends StoredForm(ParquetFormat.TypeInt96)

  /** Nanoseconds since 1970. */
  case Nanos extends StoredForm(ParquetFormat.TypeInt64)
  case Unsigned32 extends StoredForm(ParquetFormat.TypeInt32)
  case Unsigned64 extends StoredForm(ParquetFormat.TypeInt64)

/**
 * Rewrites a page whose layout, encoding or stored type the decoders do not know into one that
 * they do: a version 1 page of PLAIN values, or of dictionary codes. Every other page passes as it
 * is, so the common files do not pay for this.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] object ParquetPageForms:

  private def coded(encoding: Int): Boolean =
    encoding == ParquetFormat.RleDictionary || encoding == ParquetFormat.PlainDictionary

  /** Whether the bytes of the page can be decoded without [[plain]]. */
  def known(leaf: LeafSchema, header: ParquetMeta.PageHeaderInfo): Boolean =
    header.pageType == ParquetFormat.DataPage && (coded(header.encoding) ||
      (header.encoding == ParquetFormat.Plain && leaf.stored == StoredForm.AsIs))

  /** The encoding of the page after [[plain]]. */
  def encoding(header: ParquetMeta.PageHeaderInfo): Int =
    if coded(header.encoding) then header.encoding else ParquetFormat.Plain

  /** `page` has the layout of version 1: a length and the levels if optional, then the values. */
  def plain(
      where: String,
      leaf: LeafSchema,
      header: ParquetMeta.PageHeaderInfo,
      page: Array[Byte],
  ): Array[Byte] =
    val direct = header.encoding == ParquetFormat.Plain && leaf.stored == StoredForm.AsIs
    if coded(header.encoding) || direct || header.numValues == 0 then page
    else
      val from = if leaf.optional then 4 + levelBytes(where, page) else 0
      val count =
        if !leaf.optional then header.numValues
        else
          val (levels, end) = Rle.decodeIntsEnd(page, 4, header.numValues, 1)
          if end != 4 + levelBytes(where, page) then
            throw ScarletFailure.user(
              s"$where: the definition-level section decodes to $end bytes, its length says ${4 + levelBytes(where, page)}",
            )
          var present = 0
          var at = 0
          while at < levels.length do
            present += levels(at)
            at += 1
          present
      val physical = physicalOf(leaf)
      val values =
        converted(where, leaf, decode(where, leaf, physical, header, page, from, count), count)
      val out = new Array[Byte](from + values.length)
      System.arraycopy(page, 0, out, 0, from)
      System.arraycopy(values, 0, out, from, values.length)
      out

  /** The entries of a dictionary page, as PLAIN values of the leaf's physical type. */
  def dictionary(where: String, leaf: LeafSchema, page: Array[Byte], count: Int): Array[Byte] =
    if leaf.stored == StoredForm.AsIs then page else converted(where, leaf, page, count)

  private def physicalOf(leaf: LeafSchema): Int =
    if leaf.stored == StoredForm.AsIs then leaf.physical else leaf.stored.physical

  private def levelBytes(where: String, page: Array[Byte]): Int =
    val length = if page.length < 4 then -1 else Cursor(page, 0).littleEndian(4).toInt
    if length < 0 || length > page.length - 4 then
      throw ScarletFailure.user(
        s"$where: the definition-level section claims $length bytes, past the end of the page",
      )
    length

  /** The bytes of one PLAIN value, or 0 for a type whose values differ in length. */
  private def widthOf(where: String, leaf: LeafSchema, physical: Int): Int = physical match
    case ParquetFormat.TypeInt32 | ParquetFormat.TypeFloat => 4
    case ParquetFormat.TypeInt64 | ParquetFormat.TypeDouble => 8
    case ParquetFormat.TypeInt96 => 12
    case ParquetFormat.TypeFixed =>
      leaf.typeLength
        .filter(_ > 0)
        .getOrElse(throw ScarletFailure.user(s"$where: a FIXED leaf without a type length"))
    case _ => 0

  private def decode(
      where: String,
      leaf: LeafSchema,
      physical: Int,
      header: ParquetMeta.PageHeaderInfo,
      page: Array[Byte],
      from: Int,
      count: Int,
  ): Array[Byte] =
    val integer = physical == ParquetFormat.TypeInt32 || physical == ParquetFormat.TypeInt64
    val text = physical == ParquetFormat.TypeByteArray
    val width = widthOf(where, leaf, physical)
    header.encoding match
      case ParquetFormat.Plain => java.util.Arrays.copyOfRange(page, from, page.length)
      case ParquetFormat.DeltaBinaryPacked if integer =>
        littleEndian(ParquetDeltaBinary.section(where, page, from, count, width * 8).values, width)
      case ParquetFormat.DeltaLengthByteArray if text =>
        val lengths = lengthsAt(where, page, from, count)
        joined(where, page, lengths, new Array[Long](count), prefixed = true)
      case ParquetFormat.DeltaByteArray if text || physical == ParquetFormat.TypeFixed =>
        val shared = lengthsAt(where, page, from, count)
        val lengths = lengthsAt(where, page, shared.end, count)
        joined(where, page, lengths, shared.values, prefixed = text)
      case ParquetFormat.ByteStreamSplit if width > 0 =>
        if page.length - from < count.toLong * width then short(where)
        val out = new Array[Byte](count * width)
        var stream = 0
        while stream < width do
          var at = 0
          while at < count do
            out(at * width + stream) = page(from + stream * count + at)
            at += 1
          stream += 1
        out
      case ParquetFormat.Rle if physical == ParquetFormat.TypeBoolean =>
        val levels = Rle.decodeInts(page, from + 4, count, 1)
        val out = new Array[Byte]((count + 7) / 8)
        var at = 0
        while at < count do
          if levels(at) != 0 then out(at >> 3) = (out(at >> 3) | (1 << (at & 7))).toByte
          at += 1
        out
      case other =>
        throw ScarletFailure.unsupported(
          s"$where: ${ParquetFormat.encodingName(other)} values of physical type $physical are " +
            "not supported",
        )

  private def lengthsAt(
      where: String,
      page: Array[Byte],
      from: Int,
      count: Int,
  ): ParquetDeltaBinary.Section =
    ParquetDeltaBinary.section(where, page, from, count, 32)

  private def short(where: String): Nothing =
    throw ScarletFailure.user(s"$where: the page ends before its last value")

  /** Byte strings that start with `shared` bytes of the one before, then have `lengths` bytes. */
  private def joined(
      where: String,
      page: Array[Byte],
      lengths: ParquetDeltaBinary.Section,
      shared: Array[Long],
      prefixed: Boolean,
  ): Array[Byte] =
    val out = ByteArrayOutputStream(page.length)
    var from = lengths.end
    var before = Array.emptyByteArray
    var at = 0
    while at < shared.length do
      val keep = shared(at)
      val more = lengths.values(at)
      if more < 0L || more > page.length - from || keep < 0L || keep > before.length then
        short(where)
      val value = java.util.Arrays.copyOf(before, (keep + more).toInt)
      System.arraycopy(page, from, value, keep.toInt, more.toInt)
      if prefixed then PlainCodecs.writeLittleEndianInt(out, value.length)
      out.write(value, 0, value.length)
      if out.size > ParquetCompressionCodecs.MaxPageBytes then
        throw ScarletFailure.unsupported(s"$where: a page is too large after decoding")
      from += more.toInt
      before = value
      at += 1
    out.toByteArray

  private def littleEndian(values: Array[Long], width: Int): Array[Byte] =
    val out = new Array[Byte](values.length * width)
    var at = 0
    while at < values.length do
      if width == 4 then Rle.IntView.set(out, at * 4, values(at).toInt)
      else Rle.LongView.set(out, at * 8, values(at))
      at += 1
    out

  /** `count` PLAIN values in the leaf's stored form, as PLAIN `INT64` values. */
  private def converted(
      where: String,
      leaf: LeafSchema,
      values: Array[Byte],
      count: Int,
  ): Array[Byte] =
    if leaf.stored == StoredForm.AsIs then values
    else
      val width = widthOf(where, leaf, leaf.stored.physical)
      if values.length < count.toLong * width then short(where)
      val out = new Array[Long](count)
      var at = 0
      while at < count do
        val from = at * width
        out(at) = leaf.stored match
          case StoredForm.Unsigned32 => (Rle.IntView.get(values, from): Int).toLong & 0xffffffffL
          case StoredForm.Unsigned64 =>
            val value = Rle.LongView.get(values, from): Long
            if value < 0L then
              throw ScarletFailure.unsupported(
                s"$where: ${java.lang.Long.toUnsignedString(value)} is above the range of Int64",
              )
            value
          case StoredForm.Nanos => micros(where, Rle.LongView.get(values, from): Long)
          case StoredForm.Int96 =>
            val day = (Rle.IntView.get(values, from + 8): Int).toLong - JulianEpoch
            val inDay = micros(where, Rle.LongView.get(values, from): Long)
            if math.abs(day) > MaxDays then
              throw ScarletFailure.unsupported(s"$where: a time is outside the range of Timestamp")
            day * MicrosPerDay + inDay
          case StoredForm.AsIs => Rle.LongView.get(values, from): Long
        at += 1
      littleEndian(out, 8)

  /** The day 1970-01-01 in Julian days. */
  private inline val JulianEpoch = 2440588L
  private inline val MicrosPerDay = 86400000000L

  /** Days whose micros fit in a `Long`, with room for one more day. */
  private inline val MaxDays = 106751990L

  /** A time that has nanoseconds is refused, because no value of a Timestamp is equal to it. */
  private def micros(where: String, nanos: Long): Long =
    if nanos % 1000L != 0L then
      throw ScarletFailure.unsupported(
        s"$where: a TIMESTAMP has nanoseconds, and Scarlet keeps microseconds",
      )
    nanos / 1000L

end ParquetPageForms
