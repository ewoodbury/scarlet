package com.ewoodbury.scarlet.parquet.internal

/**
 * XXH64, seed 0, as the Parquet BloomFilter spec requires. The algorithm is the xxHash 0.1.1
 * definition; the test vectors in `TestXxHash64` pin it. Hash input is plain encoding:
 * little-endian for integers, raw bytes for byte arrays.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] object XxHash64:

  private val Prime64_1: Long = 0x9e3779b185ebca87L
  private val Prime64_2: Long = 0xc2b2ae3d27d4eb4fL
  private val Prime64_3: Long = 0x165667b19e3779f9L
  private val Prime64_4: Long = 0x85ebca77c2b2ae63L
  private val Prime64_5: Long = 0x27d4eb2f165667c5L

  private def rotl(value: Long, bits: Int): Long = java.lang.Long.rotateLeft(value, bits)

  def hash(data: Array[Byte]): Long = hash(data, 0, data.length)

  def hash(data: Array[Byte], offset: Int, length: Int): Long =
    var pos = offset
    val end = offset + length
    var h: Long =
      if length >= 32 then
        var v1 = Prime64_1 + Prime64_2
        var v2 = Prime64_2
        var v3 = 0L
        var v4 = -Prime64_1
        while pos + 32 <= end do
          v1 = round(v1, read64(data, pos)); pos += 8
          v2 = round(v2, read64(data, pos)); pos += 8
          v3 = round(v3, read64(data, pos)); pos += 8
          v4 = round(v4, read64(data, pos)); pos += 8
        var acc = rotl(v1, 1) + rotl(v2, 7) + rotl(v3, 12) + rotl(v4, 18)
        acc += round(0L, v1)
        acc += round(0L, v2)
        acc += round(0L, v3)
        acc += round(0L, v4)
        acc
      else Prime64_5 + length
    if pos + 16 <= end then
      h ^= round(0L, read64(data, pos)) * Prime64_1
      pos += 8
      h = rotl(h, 1) * Prime64_1 + Prime64_4
      h ^= round(0L, read64(data, pos)) * Prime64_1
      pos += 8
      h = rotl(h, 1) * Prime64_1 + Prime64_4
    while pos < end do
      h ^= (data(pos).toLong & 0xffL) * Prime64_5
      pos += 1
      h = rotl(h, 11) * Prime64_1
    h ^= h >>> 33
    h *= Prime64_2
    h ^= h >>> 29
    h *= Prime64_3
    h ^= h >>> 32
    h

  private def read64(data: Array[Byte], at: Int): Long =
    var value = 0L
    var shift = 0
    var i = 0
    while i < 8 do
      value |= (data(at + i).toLong & 0xffL) << shift
      shift += 8
      i += 1
    value

  private def round(acc: Long, input: Long): Long =
    rotl(acc + input * Prime64_2, 31) * Prime64_1
