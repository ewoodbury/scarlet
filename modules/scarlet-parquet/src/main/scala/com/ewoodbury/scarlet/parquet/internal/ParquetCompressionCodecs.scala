package com.ewoodbury.scarlet.parquet.internal

import io.airlift.compress.snappy.{SnappyCompressor, SnappyDecompressor}
import io.airlift.compress.zstd.{ZstdCompressor, ZstdDecompressor}
import io.airlift.compress.{Compressor, Decompressor}

/**
 * Pure-Java page codecs for Parquet Snappy and Zstd chunks. Only the page payload after the Thrift
 * page header is compressed or decompressed. Unsupported codecs are refused by name with the
 * row-group and column context; malformed compressed payloads and uncompressed payloads whose
 * length differs from the header's uncompressed size are refused with that same context.
 */
private[parquet] object ParquetCompressionCodecs:

  /** Largest page payload the reader will allocate from a header, compressed or uncompressed. */
  val MaxPageBytes: Int = 64 * 1024 * 1024

  def supported(codec: Int): Boolean =
    codec == ParquetFormat.Uncompressed || codec == ParquetFormat.Snappy ||
      codec == ParquetFormat.Zstd

  def requireSupported(codec: Int, where: String): Unit =
    if !supported(codec) then
      throw new IllegalArgumentException(
        s"$where: compression codec ${ParquetFormat.codecName(codec)} ($codec) is not supported; " +
          "this reader reads UNCOMPRESSED, SNAPPY, and ZSTD Parquet",
      )

  def requirePageSize(size: Int, label: String, where: String): Unit =
    if size < 0 || size > MaxPageBytes then
      throw new IllegalArgumentException(s"$where: $label page size $size is out of range")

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

  /** Decompresses the first `size` bytes of `input` into a buffer sized by the page header. */
  def decompress(
      codec: Int,
      input: Array[Byte],
      size: Int,
      uncompressedSize: Int,
      where: String,
  ): Array[Byte] =
    requirePageSize(uncompressedSize, "uncompressed", where)
    codec match
      case ParquetFormat.Uncompressed =>
        if size != uncompressedSize then
          throw new IllegalArgumentException(
            s"$where: uncompressed page payload is $size bytes, header expects $uncompressedSize",
          )
        input
      case ParquetFormat.Snappy =>
        decompressWith(new SnappyDecompressor, input, size, uncompressedSize, where)
      case ParquetFormat.Zstd =>
        decompressWith(new ZstdDecompressor, input, size, uncompressedSize, where)
      case other =>
        throw new IllegalArgumentException(
          s"$where: compression codec ${ParquetFormat.codecName(other)} ($other) is not supported",
        )

  private def decompressWith(
      decompressor: Decompressor,
      input: Array[Byte],
      size: Int,
      uncompressedSize: Int,
      where: String,
  ): Array[Byte] =
    val out = new Array[Byte](uncompressedSize)
    val written =
      try decompressor.decompress(input, 0, size, out, 0, uncompressedSize)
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
    out
