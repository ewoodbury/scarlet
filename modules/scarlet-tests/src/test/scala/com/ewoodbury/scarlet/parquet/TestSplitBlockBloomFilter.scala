package com.ewoodbury.scarlet.parquet.internal

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Builds a split-block filter the way the spec defines insertion, for the reader tests. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] object BloomFilterTestBuilder:

  private val Salts: Array[Long] =
    Array(0x47b6137bL, 0x44974d91L, 0x8824ad5bL, 0xa2b7289dL, 0x705495c7L, 0x2df1424bL, 0x9efc4947L, 0x5c6bfb31L)

  def build(values: Seq[Array[Byte]], numBlocks: Int): Array[Byte] =
    val bitset = new Array[Byte](numBlocks * 32)
    values.foreach { bytes =>
      val h = XxHash64.hash(bytes)
      val block = ((h >>> 32) * numBlocks.toLong) >>> 32
      val x = h.toInt
      var word = 0
      while word < 8 do
        val y = (x.toLong * Salts(word)) & 0xffffffffL
        val bit = (y >>> 27).toInt
        val index = (block * 32 + word * 4 + (bit >> 3)).toInt
        bitset(index) = (bitset(index) | (1 << (bit & 7))).toByte
        word += 1
    }
    header(numBytes = bitset.length) ++ bitset

  def header(numBytes: Int): Array[Byte] =
    val out = new ByteArrayOutputStream()
    val root = ThriftStruct(out)
    root.intField(1, numBytes.toLong)
    root.unionField(2, 1)(_ => ())
    root.unionField(3, 1)(_ => ())
    root.unionField(4, 1)(_ => ())
    root.stop()
    out.toByteArray

class TestSplitBlockBloomFilter extends AnyFlatSpec with Matchers:

  private def leInt(v: Int): Array[Byte] =
    Array(v.toByte, (v >>> 8).toByte, (v >>> 16).toByte, (v >>> 24).toByte)

  private def leLong(v: Long): Array[Byte] =
    Array.tabulate(8)(i => (v >>> (i * 8)).toByte)

  "a parsed filter" should "find every inserted int" in {
    val values = (0 to 200).map(leInt).toVector
    val filter = SplitBlockBloomFilter.parse(BloomFilterTestBuilder.build(values, 64)).get
    (0 to 200).forall(filter.findInt) shouldBe true
  }

  "a parsed filter" should "find every inserted long and text" in {
    val longs = (0L to 100L).map(leLong).toVector
    val texts = (0 to 20).map(i => s"key_$i".getBytes(StandardCharsets.UTF_8)).toVector
    val filter = SplitBlockBloomFilter.parse(BloomFilterTestBuilder.build(longs ++ texts, 64)).get
    (0L to 100L).forall(filter.findLong) shouldBe true
    (0 to 20).forall(i => filter.findText(s"key_$i")) shouldBe true
  }

  "a parsed filter" should "miss a value never inserted" in {
    val values = (0 to 10).map(leInt).toVector
    val filter = SplitBlockBloomFilter.parse(BloomFilterTestBuilder.build(values, 4)).get
    filter.findInt(999999) shouldBe false
  }

  "a corrupted header" should "parse as None" in {
    SplitBlockBloomFilter.parse(Array(0x15.toByte, 0x04.toByte, 0x04.toByte)) shouldBe Option.empty[SplitBlockBloomFilter]
    SplitBlockBloomFilter.parse(BloomFilterTestBuilder.header(33)) shouldBe Option.empty[SplitBlockBloomFilter]
    SplitBlockBloomFilter.parse(Array.empty) shouldBe Option.empty[SplitBlockBloomFilter]
  }

  "totalLength" should "name the whole filter" in {
    val bytes = BloomFilterTestBuilder.build(Vector(leInt(1), leInt(2)), 8)
    SplitBlockBloomFilter.totalLength(bytes) shouldBe Some(bytes.length)
  }
