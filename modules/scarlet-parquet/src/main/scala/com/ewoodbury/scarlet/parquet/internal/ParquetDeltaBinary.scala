package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.internal.ScarletFailure

/**
 * DELTA_BINARY_PACKED decoding for INT32 and INT64 values.
 *
 * The section opens with the block size in values, the number of miniblocks in a block and the
 * number of values, all unsigned LEB128, and then the first value as a zigzag varint. A block has
 * its smallest delta as a zigzag varint, one byte with the bit width of each miniblock, and the
 * miniblocks. A miniblock packs `delta - smallest` least-significant bit first. A value is the
 * value before it plus its delta, and the sums wrap in the width of the type.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] object ParquetDeltaBinary:

  /** The values, and the index of the first byte after the section. */
  final class Section(val values: Array[Long], val end: Int)

  def decodeInts(where: String, page: Array[Byte], from: Int, count: Int): Array[Int] =
    val values = section(where, page, from, count, 32).values
    val out = new Array[Int](values.length)
    var at = 0
    while at < values.length do
      out(at) = values(at).toInt
      at += 1
    out

  def decodeLongs(where: String, page: Array[Byte], from: Int, count: Int): Array[Long] =
    section(where, page, from, count, 64).values

  /** `count` values that start at `from`, each wrapped to `width` bits. */
  def section(
      where: String,
      page: Array[Byte],
      from: Int,
      count: Int,
      width: Int,
  ): Section =
    if count < 0 then
      throw ScarletFailure.user(
        s"$where: DELTA_BINARY_PACKED asked for a negative value count $count",
      )
    if from < 0 || from > page.length then
      throw ScarletFailure.user(
        s"$where: DELTA_BINARY_PACKED starts at $from, past the end of its page",
      )
    // A page of nulls only may leave the section out.
    if count == 0 && from == page.length then new Section(Array.emptyLongArray, from)
    else
      val reader = new Reader(page, from, where)
      val blockSize = headerCount(reader, where, "block size")
      val miniblocks = headerCount(reader, where, "miniblock count")
      val total = headerCount(reader, where, "total value count")
      if blockSize == 0 || miniblocks == 0 then
        throw ScarletFailure.user(
          s"$where: DELTA_BINARY_PACKED block size $blockSize with $miniblocks miniblocks is " +
            "not a positive shape",
        )
      if blockSize % miniblocks != 0 || (blockSize / miniblocks) % 8 != 0 then
        throw ScarletFailure.user(
          s"$where: DELTA_BINARY_PACKED block size $blockSize is not a multiple of 8 values for " +
            s"each of its $miniblocks miniblocks",
        )
      if total != count then
        throw ScarletFailure.user(
          s"$where: DELTA_BINARY_PACKED declares $total values, the page holds $count",
        )
      val out = new Array[Long](count)
      var value = wrap(reader.zigZag(), width)
      if count > 0 then out(0) = value
      val perMiniblock = blockSize / miniblocks
      var written = 1
      while written < count do
        val smallest = reader.zigZag()
        val widths = reader.skipBytes(miniblocks)
        var miniblock = 0
        while miniblock < miniblocks && written < count do
          val bits = page(widths + miniblock) & 0xff
          if bits > width then
            throw ScarletFailure.user(
              s"$where: DELTA_BINARY_PACKED bit width $bits is above $width",
            )
          val take = math.min(perMiniblock, count - written)
          reader.unpack(bits, take, out, written)
          val end = written + take
          while written < end do
            value = wrap(value + smallest + out(written), width)
            out(written) = value
            written += 1
          reader.pass(perMiniblock.toLong * bits / 8)
          miniblock += 1
      new Section(out, reader.position)

  private def headerCount(reader: Reader, where: String, name: String): Int =
    val value = reader.unsignedVarint()
    if value < 0L || value > Int.MaxValue.toLong then
      throw ScarletFailure.user(
        s"$where: DELTA_BINARY_PACKED $name $value is outside the Int range",
      )
    value.toInt

  /** Wraps `value` to `width` bits, keeping the signed low bits. */
  private def wrap(value: Long, width: Int): Long =
    if width == 32 then value.toInt.toLong else value

  private final class Reader(page: Array[Byte], private var pos: Int, where: String):

    def position: Int = pos

    private def fail(reason: String): Nothing =
      throw ScarletFailure.user(s"$where: DELTA_BINARY_PACKED data is $reason")

    def unsignedVarint(): Long =
      var value = 0L
      var shift = 0
      var open = true
      while open do
        if pos >= page.length then fail("truncated in an unsigned LEB128 value")
        val byte = page(pos).toLong & 0xffL
        pos += 1
        if shift > 63 || (shift == 63 && byte > 1) then
          fail("wrong: an unsigned LEB128 value is above 64 bits")
        value |= (byte & 0x7fL) << shift
        shift += 7
        open = (byte & 0x80L) != 0L
      value

    def zigZag(): Long =
      val unsigned = unsignedVarint()
      (unsigned >>> 1) ^ -(unsigned & 1L)

    /** Passes the bit widths of a block, and gives the index of the first. */
    def skipBytes(count: Int): Int =
      if count > page.length - pos then fail("truncated in a bit-width byte")
      val first = pos
      pos += count
      first

    /** Passes a miniblock. A writer may leave out what follows the last value of the page. */
    def pass(bytes: Long): Unit = pos = math.min(pos + bytes, page.length.toLong).toInt

    /** The next `count` values of `bits` bits, without passing them. */
    def unpack(bits: Int, count: Int, out: Array[Long], to: Int): Unit =
      if bits == 0 then java.util.Arrays.fill(out, to, to + count, 0L)
      else
        if (count.toLong * bits + 7) / 8 > page.length - pos then
          fail("truncated in bit-packed values")
        val mask = -1L >>> (64 - bits)
        var i = 0
        while i < count do
          val bit = i.toLong * bits
          val at = pos + (bit >>> 3).toInt
          val shift = (bit & 7L).toInt
          var value = word(at) >>> shift
          if shift + bits > 64 then value |= (page(at + 8) & 0xffL) << (64 - shift)
          out(to + i) = value & mask
          i += 1

    /** Eight bytes from `at`, with zeros after the end of the page. */
    private def word(at: Int): Long =
      if at + 8 <= page.length then Rle.LongView.get(page, at): Long
      else
        var value = 0L
        var i = at
        while i < page.length do
          value |= (page(i) & 0xffL) << (8 * (i - at))
          i += 1
        value

end ParquetDeltaBinary
