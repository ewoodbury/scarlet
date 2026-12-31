package com.ewoodbury.scarlet.parquet

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.util.Arrays
import java.util.zip.{DataFormatException, GZIPOutputStream}

import io.airlift.compress.snappy.SnappyCompressor
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.ScarletUserFailure
import com.ewoodbury.scarlet.parquet.internal.{GzipPage, SnappyPage}

/**
 * Assignment 1323: corrupt GZIP and Snappy page payloads raise `ScarletUserFailure` with the
 * messages unchanged. Every case goes through the page codecs directly and asserts the exact class
 * with `getClass`, not just the `IllegalArgumentException` superclass.
 */
class TestParquetCompressionErrors1323 extends AnyFlatSpec with Matchers:

  private def gzipOf(payload: Array[Byte]): Array[Byte] =
    val packed = new ByteArrayOutputStream()
    val stream = new GZIPOutputStream(packed)
    stream.write(payload)
    stream.close()
    packed.toByteArray

  private def packed(bytes: Array[Byte]): Array[Byte] =
    val compressor = new SnappyCompressor
    val room = new Array[Byte](compressor.maxCompressedLength(bytes.length))
    Arrays.copyOf(room, compressor.compress(bytes, 0, bytes.length, room, 0, room.length))

  private def gzipFailure(
      input: Array[Byte],
      size: Int,
      out: Array[Byte],
      expected: Int,
  ): IllegalArgumentException =
    the[IllegalArgumentException] thrownBy
      GzipPage.decompress(input, size, out, 0, expected, "test")

  "GZIP" should "refuse a truncated stream as a user failure" in {
    val compressed = gzipOf("hello parquet".getBytes(StandardCharsets.UTF_8))
    val thrown = gzipFailure(
      compressed.take(compressed.length / 2),
      compressed.length / 2,
      new Array[Byte](64),
      13,
    )
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage should include("test: compressed page payload is corrupt")
  }

  it should "refuse a payload without a gzip header as a user failure" in {
    val plain = "not a gzip payload at all".getBytes(StandardCharsets.UTF_8)
    val thrown = gzipFailure(plain, plain.length, new Array[Byte](plain.length), plain.length)
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage should include("the payload does not start with a gzip header")
  }

  it should "refuse a corrupt deflate stream, keeping the DataFormatException cause" in {
    // A valid gzip header, then a deflate block whose BTYPE is the reserved value 11.
    val corrupt = Array[Byte](
      0x1f.toByte,
      0x8b.toByte,
      8,
      0,
      0,
      0,
      0,
      0,
      0,
      0xff.toByte,
      0xff.toByte,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
    )
    val thrown = gzipFailure(corrupt, corrupt.length, new Array[Byte](64), 13)
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    Option(thrown.getCause).isDefined shouldBe true
    thrown.getCause.getClass shouldBe classOf[DataFormatException]
    thrown.getMessage should include("compressed page payload is corrupt")
  }

  it should "refuse a bad trailer checksum and a bad trailer length as user failures" in {
    val compressed = gzipOf("hello parquet".getBytes(StandardCharsets.UTF_8))
    val badCrc = compressed.clone()
    badCrc(compressed.length - 8) = ((badCrc(compressed.length - 8) ^ 0x01.toByte).toByte)
    val crcThrown = gzipFailure(badCrc, badCrc.length, new Array[Byte](64), 13)
    crcThrown.getClass shouldBe classOf[ScarletUserFailure]
    crcThrown.getMessage should include("the decoded page fails its gzip checksum")

    val badLength = compressed.clone()
    badLength(compressed.length - 1) = ((badLength(compressed.length - 1) ^ 0x01.toByte).toByte)
    val lengthThrown = gzipFailure(badLength, badLength.length, new Array[Byte](64), 13)
    lengthThrown.getClass shouldBe classOf[ScarletUserFailure]
    lengthThrown.getMessage should include("the decoded page length differs from its gzip trailer")
  }

  it should "refuse a decoded size that differs from the header as a user failure" in {
    val compressed = gzipOf("hello parquet".getBytes(StandardCharsets.UTF_8))
    val thrown = gzipFailure(compressed, compressed.length, new Array[Byte](64), 14)
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage should include("compressed page decoded to 13 bytes, header expects 14")
  }

  "Snappy" should "refuse a header length that differs from the target as a user failure" in {
    val block = packed("hello parquet".getBytes(StandardCharsets.UTF_8))
    val page = new SnappyPage
    val thrown = the[IllegalArgumentException] thrownBy
      page.open(block, block.length, new Array[Byte](64), 0, 12)
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage should include("compressed page decoded to 13 bytes, header expects 12")
  }

  it should "refuse a truncated block as a user failure" in {
    val block = packed("hello parquet".getBytes(StandardCharsets.UTF_8))
    val page = new SnappyPage
    val thrown = the[IllegalArgumentException] thrownBy {
      page.open(block.take(block.length - 1), block.length - 1, new Array[Byte](64), 0, 13)
      page.fill(13)
    }
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage should include("compressed page payload is corrupt")
  }

  it should "refuse a copy that starts before the page as a user failure" in {
    // Header length 4, then a type-1 copy of length 4 at distance 1, before any output exists.
    val block = Array(4.toByte, 1.toByte, 1.toByte)
    val page = new SnappyPage
    val thrown = the[IllegalArgumentException] thrownBy {
      page.open(block, block.length, new Array[Byte](64), 0, 4)
      page.fill(4)
    }
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage should include("a copy starts before the page")
  }

  it should "refuse a bad header length encoding as a user failure" in {
    // A lone continuation byte: the length varint never terminates within the block.
    val block = Array(0x80.toByte)
    val page = new SnappyPage
    val thrown = the[IllegalArgumentException] thrownBy
      page.open(block, block.length, new Array[Byte](64), 0, 1)
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage should include("its length is not valid")
  }
