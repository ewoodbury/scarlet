package com.ewoodbury.scarlet.parquet.internal

import java.nio.charset.StandardCharsets

import scala.util.control.NonFatal

/**
 * A Parquet split-block Bloom filter, read from a column chunk's filter bytes. The header is
 * Thrift compact (`BloomFilterHeader`: numBytes, algorithm, hash, compression); only the
 * split-block algorithm, XXH64 hash and uncompressed form are read. Any other shape, a truncated
 * header, or a bitset shorter than the header says returns `None`, so the caller keeps the row
 * group: a filter is never allowed to drop a row it cannot prove absent.
 */
private[parquet] final class SplitBlockBloomFilter private (bitset: Array[Byte]):
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private val numBlocks: Int = bitset.length / 32

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def find(bytes: Array[Byte]): Boolean =
    if numBlocks < 1 then false
    else
      val h = XxHash64.hash(bytes)
      val block = ((h >>> 32) * numBlocks.toLong) >>> 32
      blockCheck(bitset, (block * 32).toInt, h.toInt)

  def findInt(value: Int): Boolean =
    find(Array(value.toByte, (value >>> 8).toByte, (value >>> 16).toByte, (value >>> 24).toByte))

  def findLong(value: Long): Boolean =
    find(Array.tabulate(8)(i => (value >>> (i * 8)).toByte))

  def findText(text: String): Boolean =
    find(text.getBytes(StandardCharsets.UTF_8))

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def blockCheck(bitset: Array[Byte], at: Int, x: Int): Boolean =
    var word = 0
    while word < 8 do
      val y = (x.toLong * SplitBlockBloomFilter.Salts(word)) & 0xffffffffL
      val bit = (y >>> 27).toInt
      if ((bitset(at + word * 4 + (bit >> 3)) >>> (bit & 7)) & 1) == 0 then return false
      word += 1
    true

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] object SplitBlockBloomFilter:

  /** The eight odd salts from the Parquet BloomFilter spec. */
  private val Salts: Array[Long] =
    Array(0x47b6137bL, 0x44974d91L, 0x8824ad5bL, 0xa2b7289dL, 0x705495c7L, 0x2df1424bL,
      0x9efc4947L, 0x5c6bfb31L)

  /** Header length plus the bitset size it names, when the header is well-formed. */
  def totalLength(bytes: Array[Byte]): Option[Int] =
    try
      val reader = ThriftReader(bytes)
      var numBytes = -1
      var members = 0
      reader.eachField { header =>
        reader.fieldId(header) match
          case 1 => numBytes = reader.zigZagInt()
          case 2 | 3 | 4 => if unionMember(reader).contains(1) then members += 1
          case _ => reader.skip(header & 0x0f)
      }
      if members == 3 && numBytes > 0 && numBytes % 32 == 0 then Some(reader.position + numBytes)
      else None
    catch case NonFatal(_) => None

  /** The member id of a union field, skipping its (empty) member struct and the union stop. */
  private def unionMember(reader: ThriftReader): Option[Int] =
    // `skipStruct` restores the member id as the last field id; restore the union
    // field's id instead, or the caller's next delta decodes from the member id.
    val saved = reader.lastFieldId
    reader.beginStruct()
    val inner = reader.fieldHeader()
    val result =
      if inner == 0 then None
      else
        val member = reader.fieldId(inner)
        reader.skip(Thrift.StructType)
        val stop = reader.fieldHeader()
        if stop != 0 then throw new IllegalArgumentException("a union field did not end")
        Some(member)
    reader.restoreFieldId(saved)
    result

  /**
   * Parses filter bytes: the Thrift header, then the bitset. `None` when the header is missing a
   * field, names another algorithm, hash or compression, or the bitset is not a whole number of
   * 32-byte blocks.
   */
  def parse(bytes: Array[Byte]): Option[SplitBlockBloomFilter] =
    try
      val reader = ThriftReader(bytes)
      var numBytes = -1
      var algorithm: Option[Int] = None
      var hash: Option[Int] = None
      var compression: Option[Int] = None
      reader.eachField { header =>
        reader.fieldId(header) match
          case 1 => numBytes = reader.zigZagInt()
          case 2 => algorithm = unionMember(reader)
          case 3 => hash = unionMember(reader)
          case 4 => compression = unionMember(reader)
          case _ => reader.skip(header & 0x0f)
      }
      if numBytes <= 0 || numBytes % 32 != 0 || algorithm != Some(1) || hash != Some(
          1,
        ) || compression != Some(1)
      then None
      else if reader.position + numBytes > bytes.length then None
      else
        Some(
          new SplitBlockBloomFilter(
            java.util.Arrays.copyOfRange(bytes, reader.position, reader.position + numBytes),
          ),
        )
    catch case NonFatal(_) => None
