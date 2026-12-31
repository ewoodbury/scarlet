package com.ewoodbury.scarlet.parquet.internal

import java.util.zip.{CRC32, DataFormatException, Inflater}

import com.ewoodbury.scarlet.core.internal.ScarletFailure

/**
 * One GZIP page payload, decompressed with the JDK's `java.util.zip` and no new dependency. The
 * Parquet contract is a single gzip member for the whole payload: a 10-byte header, a raw DEFLATE
 * stream, and an 8-byte CRC32/ISIZE trailer. Every part is checked, so a corrupt payload is
 * refused with the row-group and column context instead of decoding to wrong bytes.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] object GzipPage:

  /** The gzip header's fixed fields: magic, method, flags, time, extra, and operating system. */
  private val HeaderBytes = 10

  /** The trailer's CRC32 and input-size fields. */
  private val TrailerBytes = 8

  /**
   * Decompresses the first `size` bytes of `input` into `uncompressedSize` bytes of `out` at `at`.
   */
  def decompress(
      input: Array[Byte],
      size: Int,
      out: Array[Byte],
      at: Int,
      uncompressedSize: Int,
      where: String,
  ): Unit =
    val body = headerEnd(input, size, where)
    if body + TrailerBytes > size then corrupt(where, "the gzip stream is too short")
    val inflater = new Inflater(true)
    inflater.setInput(input, body, size - body - TrailerBytes)
    var written = 0
    var totalIn = 0L
    try
      while !inflater.finished() do
        val step =
          try inflater.inflate(out, at + written, uncompressedSize - written)
          catch
            case error: DataFormatException =>
              throw ScarletFailure.user(
                s"$where: compressed page payload is corrupt: ${error.getMessage}",
                error,
              )
        if step == 0 && !inflater.finished() then
          throw ScarletFailure.user(
            s"$where: compressed page payload is corrupt: it ends early",
          )
        written += step
      totalIn = inflater.getTotalIn
    finally inflater.end()
    if written != uncompressedSize then
      throw ScarletFailure.user(
        s"$where: compressed page decoded to $written bytes, header expects $uncompressedSize",
      )
    if totalIn != (size - body - TrailerBytes).toLong then
      throw ScarletFailure.user(
        s"$where: compressed page payload is corrupt: bytes follow the deflate stream",
      )
    checkTrailer(input, size - TrailerBytes, out, at, written, where)

  /** Where the DEFLATE stream starts, past the fixed and optional header fields. */
  private def headerEnd(input: Array[Byte], size: Int, where: String): Int =
    if size < HeaderBytes + TrailerBytes then corrupt(where, "the gzip stream is too short")
    if (input(0) & 0xff) != 0x1f || (input(1) & 0xff) != 0x8b then
      corrupt(where, "the payload does not start with a gzip header")
    if (input(2) & 0xff) != 8 then corrupt(where, "the gzip payload is not deflated")
    var at = HeaderBytes
    val flags = input(3) & 0xff
    if (flags & 4) != 0 then
      if at + 2 > size then corrupt(where, "the gzip header ends early")
      val extraLength = littleEndian(input, at, 2)
      at += 2 + extraLength
    if (flags & 8) != 0 then at = skipString(input, at, size, where)
    if (flags & 16) != 0 then at = skipString(input, at, size, where)
    if (flags & 2) != 0 then at += 2
    if at + TrailerBytes > size then corrupt(where, "the gzip header ends early")
    at

  /** Past the zero-terminated name or comment field. */
  private def skipString(input: Array[Byte], from: Int, size: Int, where: String): Int =
    var at = from
    while at < size && input(at) != 0.toByte do at += 1
    if at >= size then corrupt(where, "the gzip header ends early")
    at + 1

  /** The CRC32 of the decoded bytes and the decoded length, both from the trailer. */
  private def checkTrailer(
      input: Array[Byte],
      trailer: Int,
      out: Array[Byte],
      at: Int,
      written: Int,
      where: String,
  ): Unit =
    val crc = new CRC32
    crc.update(out, at, written)
    if crc.getValue.toInt != littleEndian(input, trailer, 4) then
      corrupt(where, "the decoded page fails its gzip checksum")
    if (written & 0xffffffffL) != (littleEndian(input, trailer + 4, 4).toLong & 0xffffffffL) then
      corrupt(where, "the decoded page length differs from its gzip trailer")

  private def littleEndian(bytes: Array[Byte], from: Int, width: Int): Int =
    var value = 0
    var i = 0
    while i < width do
      value |= (bytes(from + i) & 0xff) << (8 * i)
      i += 1
    value

  private def corrupt(where: String, why: String): Nothing =
    throw ScarletFailure.user(s"$where: compressed page payload is corrupt: $why")
