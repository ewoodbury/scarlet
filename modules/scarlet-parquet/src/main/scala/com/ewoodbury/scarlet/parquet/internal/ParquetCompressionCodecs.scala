package com.ewoodbury.scarlet.parquet.internal

import io.airlift.compress.snappy.SnappyCompressor
import io.airlift.compress.zstd.{ZstdCompressor, ZstdDecompressor}
import io.airlift.compress.{Compressor, Decompressor}

/**
 * Pure-Java page codecs for Parquet Snappy, GZIP, and Zstd chunks. Only the page payload after the
 * Thrift page header is compressed or decompressed. Unsupported codecs are refused by name with
 * the row-group and column context; malformed compressed payloads and uncompressed payloads whose
 * length differs from the header's uncompressed size are refused with that same context.
 */
private[parquet] object ParquetCompressionCodecs:

  /**
   * Compressed size the short header accepts. A larger page is read through the long header, up to
   * [[MaxArrayBytes]]. The writer does not consult this cap: a page is at most 20,000 rows.
   */
  val MaxPageBytes: Int = 64 * 1024 * 1024

  /** Largest `Array[Byte]` a page may allocate. A header above this is refused by name. */
  val MaxArrayBytes: Int = Int.MaxValue - 8

  def supported(codec: Int): Boolean =
    codec == ParquetFormat.Uncompressed || codec == ParquetFormat.Snappy ||
      codec == ParquetFormat.Gzip || codec == ParquetFormat.Zstd

  def requireSupported(codec: Int, where: String): Unit =
    if !supported(codec) then
      throw new IllegalArgumentException(
        s"$where: compression codec ${ParquetFormat.codecName(codec)} ($codec) is not supported; " +
          "this reader reads UNCOMPRESSED, SNAPPY, GZIP, and ZSTD Parquet",
      )

  def requirePageSize(size: Int, label: String, where: String): Unit =
    if size < 0 || size > MaxArrayBytes then
      throw new IllegalArgumentException(
        s"$where: $label page size $size is out of range; the limit is $MaxArrayBytes bytes",
      )

  /** Compresses a page payload with `codec`; the caller owns the returned array. */
  def compress(codec: Int, input: Array[Byte], where: String): Array[Byte] =
    codec match
      case ParquetFormat.Uncompressed => input
      case ParquetFormat.Snappy => compressWith(new SnappyCompressor, input)
      case ParquetFormat.Zstd => compressWith(new ZstdCompressor, input)
      case other =>
        throw new IllegalArgumentException(
          s"$where: compression codec ${ParquetFormat.codecName(other)} ($other) is not supported",
        )

  private def compressWith(compressor: Compressor, input: Array[Byte]): Array[Byte] =
    val capacity = compressor.maxCompressedLength(input.length)
    val out = new Array[Byte](capacity)
    val written = compressor.compress(input, 0, input.length, out, 0, capacity)
    java.util.Arrays.copyOf(out, written)

  /** An uncompressed page must be as long as its header says. */
  def requireWhole(size: Int, uncompressedSize: Int, where: String): Unit =
    if size != uncompressedSize then
      throw new IllegalArgumentException(
        s"$where: uncompressed page payload is $size bytes, header expects $uncompressedSize",
      )

  /** Decompresses the first `size` bytes of `input` into `uncompressedSize` bytes of `out`. */
  def decompress(
      codec: Int,
      input: Array[Byte],
      size: Int,
      out: Array[Byte],
      at: Int,
      uncompressedSize: Int,
      where: String,
  ): Unit =
    codec match
      case ParquetFormat.Snappy =>
        named(where) {
          val block = new SnappyPage
          block.open(input, size, out, at, uncompressedSize)
          block.fill(at + uncompressedSize)
        }
      case ParquetFormat.Gzip =>
        GzipPage.decompress(input, size, out, at, uncompressedSize, where)
      case ParquetFormat.Zstd =>
        unpack(new ZstdDecompressor, input, size, out, at, uncompressedSize, where)
      case other =>
        throw new IllegalArgumentException(
          s"$where: compression codec ${ParquetFormat.codecName(other)} ($other) is not supported",
        )

  /** Runs `step` of a Snappy page. What it refuses is reported with `where`. */
  def named(where: String)(step: => Unit): Unit =
    try step
    catch
      case error: RuntimeException =>
        throw new IllegalArgumentException(s"$where: ${error.getMessage}", error)

  private def unpack(
      decompressor: Decompressor,
      input: Array[Byte],
      size: Int,
      out: Array[Byte],
      at: Int,
      uncompressedSize: Int,
      where: String,
  ): Unit =
    val written =
      try decompressor.decompress(input, 0, size, out, at, uncompressedSize)
      catch
        case error: RuntimeException =>
          throw new IllegalArgumentException(
            s"$where: compressed page payload is corrupt: ${error.getMessage}",
            error,
          )
    if written != uncompressedSize then
      throw new IllegalArgumentException(
        s"$where: compressed page decoded to $written bytes, header expects $uncompressedSize",
      )
