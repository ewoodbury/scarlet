package com.ewoodbury.scarlet.parquet.internal

import java.io.ByteArrayOutputStream

import com.ewoodbury.scarlet.core.internal.ScarletFailure

/**
 * Data page version 2 (DATA_PAGE_V2) decoding, shaped for the v1 reader.
 *
 * A v2 page stores its repetition and definition levels uncompressed ahead of the values, and only
 * the values are compressed (and only when the header's `is_compressed` says so); the header's
 * `compressed_size` still counts the whole on-disk page, levels included. The v1 reader expects a
 * length-prefixed definition-level section followed by the decompressed values, so a v2 page is
 * normalized here into exactly that layout: the definition-level bytes are copied verbatim behind
 * a four-byte little-endian length, and the values are decompressed. The repetition levels are
 * validated (flat columns carry only zeros) and dropped.
 *
 * This object reads only at page granularity; it never runs per row.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] object ParquetV2Pages:

  /**
   * Reads one v2 page and returns it in the v1 layout `ParquetFileReader.readDataPage` decodes.
   */
  def read(
      where: String,
      leaf: LeafSchema,
      codec: Int,
      pageStart: Long,
      header: ParquetMeta.PageHeaderInfo,
      readBytes: (Long, Array[Byte], Int, Int, String) => Unit,
  ): Array[Byte] =
    if header.numValues < 0 || header.numRows < 0 || header.numNulls < 0 then
      throw ScarletFailure.user(s"$where: a v2 data page header is missing its counts")
    if header.numNulls > header.numValues then
      throw ScarletFailure.user(
        s"$where: a v2 data page reports ${header.numNulls} nulls in ${header.numValues} values",
      )
    if header.numRows != header.numValues then
      throw ScarletFailure.unsupported(
        s"$where: a v2 data page holds ${header.numValues} values in ${header.numRows} rows; " +
          "nested columns are not supported",
      )
    if header.definitionLevelByteLength < 0 || header.repetitionLevelByteLength < 0 then
      throw ScarletFailure.user(s"$where: a v2 data page has a negative level length")
    if !leaf.optional && header.definitionLevelByteLength != 0 then
      throw ScarletFailure.user(
        s"$where: a required leaf carries ${header.definitionLevelByteLength} definition-level bytes",
      )
    if leaf.optional && header.numValues > 0 && header.definitionLevelByteLength == 0 then
      throw ScarletFailure.user(
        s"$where: an optional leaf's v2 data page has no definition-level section",
      )
    val valuesSize = header.uncompressedSize - header.repetitionLevelByteLength -
      header.definitionLevelByteLength
    if valuesSize < 0 then
      throw ScarletFailure.user(
        s"$where: a v2 data page's level lengths exceed its uncompressed size " +
          s"${header.uncompressedSize}",
      )
    val repBytes = new Array[Byte](header.repetitionLevelByteLength)
    readBytes(pageStart, repBytes, 0, repBytes.length, where)
    val defBytes = new Array[Byte](header.definitionLevelByteLength)
    readBytes(
      pageStart + header.repetitionLevelByteLength,
      defBytes,
      0,
      defBytes.length,
      where,
    )
    validateRepetition(where, repBytes, header.numValues)
    validateDefinition(where, leaf, defBytes, header)
    val values =
      decompressValues(
        where,
        codec,
        pageStart,
        header,
        valuesSize,
        readBytes,
        Vector(repBytes, defBytes),
      )
    val out = ByteArrayOutputStream()
    if leaf.optional then
      PlainCodecs.writeLittleEndianInt(out, defBytes.length)
      out.write(defBytes)
    out.write(values)
    out.toByteArray

  /** Decodes a level section, reporting a truncated or malformed run with `where`. */
  private def decodeLevels(
      where: String,
      bytes: Array[Byte],
      count: Int,
      bitWidth: Int,
  ): Array[Int] =
    try Rle.decodeInts(bytes, 0, count, bitWidth)
    catch
      case caught: IndexOutOfBoundsException =>
        throw ScarletFailure.user(
          s"$where: a v2 data page's level section is truncated or malformed",
          caught,
        )

  /** Flat columns have maximum repetition level zero, so every repetition value must be zero. */
  private def validateRepetition(where: String, bytes: Array[Byte], numValues: Int): Unit =
    if bytes.nonEmpty then
      val levels = decodeLevels(where, bytes, numValues, 0)
      if levels.exists(_ != 0) then
        throw ScarletFailure.unsupported(
          s"$where: a v2 data page's repetition levels are not all zero; nested columns are " +
            "not supported",
        )

  /** The definition runs must decode to `numValues` levels with `numNulls` absent. */
  private def validateDefinition(
      where: String,
      leaf: LeafSchema,
      bytes: Array[Byte],
      header: ParquetMeta.PageHeaderInfo,
  ): Unit =
    if leaf.optional && header.numValues > 0 then
      val levels = decodeLevels(where, bytes, header.numValues, 1)
      var absent = 0
      var present = 0
      var index = 0
      while index < levels.length do
        if levels(index) == 0 then absent += 1
        else if levels(index) == 1 then present += 1
        else
          throw ScarletFailure.user(
            s"$where: a v2 data page's definition level ${levels(index)} exceeds the maximum of 1",
          )
        index += 1
      if absent != header.numNulls then
        throw ScarletFailure.user(
          s"$where: a v2 data page's definition levels mark $absent nulls, its header says " +
            s"${header.numNulls}",
        )
      if present + absent != header.numValues then
        throw ScarletFailure.user(
          s"$where: a v2 data page's definition levels decode to ${present + absent} values, " +
            s"its header says ${header.numValues}",
        )

  /**
   * The values section, decompressed when the header says so and copied whole otherwise. The
   * header's `compressed_size` is the whole on-disk page (levels included), so the values occupy
   * `compressed_size - repetition_level_byte_length - definition_level_byte_length` bytes.
   */
  def decompressValues(
      where: String,
      codec: Int,
      pageStart: Long,
      header: ParquetMeta.PageHeaderInfo,
      valuesSize: Int,
      readBytes: (Long, Array[Byte], Int, Int, String) => Unit,
      prefix: Vector[Array[Byte]] = Vector.empty,
  ): Array[Byte] =
    val packedSize =
      header.compressedSize - header.repetitionLevelByteLength - header.definitionLevelByteLength
    if packedSize < 0 then
      throw ScarletFailure.user(
        s"$where: a v2 data page's level lengths exceed its compressed size ${header.compressedSize}",
      )
    val valuesAt = pageStart + header.repetitionLevelByteLength + header.definitionLevelByteLength
    if header.isCompressed && codec != ParquetFormat.Uncompressed then
      ParquetCompressionCodecs.requirePageSize(valuesSize, "uncompressed", where)
      val out = new Array[Byte](valuesSize)
      val packed = new Array[Byte](packedSize)
      readBytes(valuesAt, packed, 0, packed.length, where)
      checkPageCrc(where, header, prefix, packed)
      ParquetCompressionCodecs.decompress(codec, packed, packed.length, out, 0, valuesSize, where)
      out
    else
      ParquetCompressionCodecs.requireWhole(packedSize, valuesSize, where)
      val out = new Array[Byte](valuesSize)
      readBytes(valuesAt, out, 0, valuesSize, where)
      checkPageCrc(where, header, prefix, out)
      out

  /**
   * The v2 page CRC covers the stored page: repetition/definition bytes then compressed values.
   */
  private def checkPageCrc(
      where: String,
      header: ParquetMeta.PageHeaderInfo,
      prefix: Vector[Array[Byte]],
      values: Array[Byte],
  ): Unit =
    header.crc.foreach { expected =>
      val actual = new java.util.zip.CRC32()
      var total = values.length
      prefix.foreach { bytes =>
        actual.update(bytes)
        total += bytes.length
      }
      actual.update(values)
      if total != header.compressedSize then
        throw ScarletFailure.user(
          s"$where: a v2 data page has $total stored bytes, its header says ${header.compressedSize}",
        )
      if actual.getValue.toInt != expected then
        throw ScarletFailure.user(
          s"$where: the page CRC does not match the page stored in the file; the file is damaged",
        )
    }

end ParquetV2Pages
