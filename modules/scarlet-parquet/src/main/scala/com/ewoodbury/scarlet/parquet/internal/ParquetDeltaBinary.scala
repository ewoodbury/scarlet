package com.ewoodbury.scarlet.parquet.internal

/**
 * DELTA_BINARY_PACKED decoding for INT32 and INT64 values.
 *
 * The section opens with three unsigned LEB128 counts: the block size in values, the number of
 * miniblocks in a block, and the total value count. Each block stores its first value as a zigzag
 * varint, then one header per miniblock: a zigzag varint minimum delta, one bit-width byte per
 * value in the miniblock, and the values bit-packed little-endian as `delta - minDelta`. A value
 * is the previous value plus its delta; 32-bit and 64-bit arithmetic wrap as the specification
 * defines. The decoder returns primitive arrays, so a later encoding built on the same block shape
 * can reuse the value-writing side.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] object ParquetDeltaBinary:

  def decodeInts(where: String, page: Array[Byte], from: Int, count: Int): Array[Int] =
    if count < 0 then
      throw new IllegalArgumentException(
        s"$where: DELTA_BINARY_PACKED asked for a negative value count $count",
      )
    if count == 0 then Array.emptyIntArray
    else
      val values = decode(where, page, from, count, width = 32)
      val out = new Array[Int](values.length)
      var at = 0
      while at < values.length do
        out(at) = values(at).toInt
        at += 1
      out

  def decodeLongs(where: String, page: Array[Byte], from: Int, count: Int): Array[Long] =
    if count < 0 then
      throw new IllegalArgumentException(
        s"$where: DELTA_BINARY_PACKED asked for a negative value count $count",
      )
    if count == 0 then Array.emptyLongArray
    else decode(where, page, from, count, width = 64)

  /**
   * The bit width a leaf's physical type needs, refusing a type DELTA_BINARY_PACKED cannot carry.
   */
  private def widthFor(where: String, leaf: LeafSchema): Int =
    if leaf.physical == ParquetFormat.TypeInt32 then 32
    else if leaf.physical == ParquetFormat.TypeInt64 then 64
    else
      throw new IllegalArgumentException(
        s"$where: DELTA_BINARY_PACKED values of physical type ${leaf.physical} are not supported",
      )

  private def addDelta(where: String, leaf: LeafSchema, buffer: ColumnBuffer, value: Long): Unit =
    if leaf.physical == ParquetFormat.TypeInt32 then
      ParquetBufferWrites.addInt(where, buffer, value.toInt)
    else ParquetBufferWrites.addLong(where, buffer, value)

  /** Writes a DELTA_BINARY_PACKED page's values, interleaving nulls by definition level. */
  def writeDelta(
      where: String,
      leaf: LeafSchema,
      buffer: ColumnBuffer,
      page: Array[Byte],
      valueStart: Int,
      levels: Array[Int],
      allPresent: Boolean,
      nonNull: Int,
  ): Unit =
    val values = decode(where, page, valueStart, nonNull, widthFor(where, leaf))
    if allPresent then
      var slot = 0
      while slot < nonNull do
        addDelta(where, leaf, buffer, values(slot))
        slot += 1
    else
      var slot = 0
      var index = 0
      while index < levels.length do
        if levels(index) == 0 then buffer.addAbsent()
        else
          addDelta(where, leaf, buffer, values(slot))
          slot += 1
        index += 1

  /**
   * Writes the picked rows of a DELTA_BINARY_PACKED page: `slots` holds each picked row's value
   * index, or -1 for a null.
   */
  def writePicked(
      where: String,
      leaf: LeafSchema,
      buffer: ColumnBuffer,
      page: Array[Byte],
      valueStart: Int,
      count: Int,
      slots: Array[Int],
      live: Int,
  ): Unit =
    val decoded = decode(where, page, valueStart, count, widthFor(where, leaf))
    var at = 0
    while at < live do
      if slots(at) >= 0 then addDelta(where, leaf, buffer, decoded(slots(at)))
      else buffer.addAbsent()
      at += 1

  /** The decoded values, each wrapped to `width` bits and stored as a long. */
  def decode(
      where: String,
      page: Array[Byte],
      from: Int,
      count: Int,
      width: Int,
  ): Array[Long] =
    if count == 0 then return Array.emptyLongArray
    if from < 0 || from > page.length then
      throw new IllegalArgumentException(
        s"$where: DELTA_BINARY_PACKED starts at $from, past the end of its page",
      )
    val reader = new Reader(page, from, where)
    val blockSize = headerCount(reader, where, "block size")
    val numMiniblocks = headerCount(reader, where, "miniblock count")
    val total = headerCount(reader, where, "total value count")
    if blockSize <= 0L || numMiniblocks <= 0L then
      throw new IllegalArgumentException(
        s"$where: DELTA_BINARY_PACKED block size $blockSize with $numMiniblocks miniblocks is " +
          "not a positive shape",
      )
    if total != count.toLong then
      throw new IllegalArgumentException(
        s"$where: DELTA_BINARY_PACKED declares $total values, the page holds $count",
      )
    if blockSize % numMiniblocks != 0L then
      throw new IllegalArgumentException(
        s"$where: DELTA_BINARY_PACKED block size $blockSize is not a multiple of its " +
          s"$numMiniblocks miniblocks",
      )
    val miniblockSize = (blockSize / numMiniblocks).toInt
    val out = new Array[Long](count)
    var written = 0
    var previous = 0L
    while written < count do
      val inBlock = math.min(blockSize.toInt, count - written)
      previous = wrap(reader.zigZag(), width)
      out(written) = previous
      written += 1
      var remainingInBlock = inBlock - 1
      var inMiniblock = 0
      // Every miniblock of a block carries a header, even a trailing one with no values left.
      while inMiniblock < numMiniblocks do
        val take = math.min(miniblockSize, remainingInBlock)
        remainingInBlock -= take
        val minDelta = reader.zigZag()
        val widths = new Array[Int](take)
        var slot = 0
        while slot < take do
          widths(slot) = reader.byte()
          if widths(slot) > width then
            throw new IllegalArgumentException(
              s"$where: DELTA_BINARY_PACKED bit width ${widths(slot)} is above $width",
            )
          slot += 1
        slot = 0
        while slot < take do
          val delta =
            if width == 32 then wrap(minDelta.toInt + reader.bits(widths(slot)).toInt, 32)
            else minDelta + reader.bits(widths(slot))
          previous = wrap(previous + delta, width)
          out(written) = previous
          written += 1
          slot += 1
        reader.align()
        inMiniblock += 1
    out

  /** A header count that must be a positive `Int` (the total may be zero only when `count` is). */
  private def headerCount(reader: Reader, where: String, name: String): Long =
    val value = reader.unsignedVarint()
    if value < 0L || value > Int.MaxValue.toLong then
      throw new IllegalArgumentException(
        s"$where: DELTA_BINARY_PACKED $name $value is outside the Int range",
      )
    value

  /** Wraps `value` to `width` bits, keeping the signed low bits. */
  private def wrap(value: Long, width: Int): Long =
    if width == 32 then value.toInt.toLong else value

  private final class Reader(page: Array[Byte], private var pos: Int, where: String):
    private var bitPos = 0

    private def fail(reason: String): Nothing =
      throw new IllegalArgumentException(s"$where: DELTA_BINARY_PACKED data is $reason")

    def unsignedVarint(): Long =
      var value = 0L
      var shift = 0
      while shift < 64 do
        if pos >= page.length then fail("truncated in an unsigned LEB128 value")
        val byte = page(pos).toLong & 0xffL
        pos += 1
        if shift == 63 && byte > 1 then fail("has an unsigned LEB128 value above 64 bits")
        value |= (byte & 0x7fL) << shift
        if (byte & 0x80L) == 0L then return value
        shift += 7
      fail("has an unsigned LEB128 value above 64 bits")

    def zigZag(): Long =
      val unsigned = unsignedVarint()
      (unsigned >>> 1) ^ -(unsigned & 1L)

    def byte(): Int =
      if pos >= page.length then fail("truncated in a bit-width byte")
      val value = page(pos).toInt & 0xff
      pos += 1
      value

    /** Reads `width` bits, least-significant bit first, across byte boundaries. */
    def bits(width: Int): Long =
      var value = 0L
      var read = 0
      while read < width do
        if pos >= page.length then fail("truncated in bit-packed values")
        val bit = (page(pos).toInt >> bitPos) & 1
        if bit != 0 then value |= 1L << read
        read += 1
        bitPos += 1
        if bitPos == 8 then
          bitPos = 0
          pos += 1
      value

    /** Skips the padding to the next byte after a miniblock's bit-packed values. */
    def align(): Unit =
      if bitPos != 0 then
        bitPos = 0
        pos += 1

end ParquetDeltaBinary
