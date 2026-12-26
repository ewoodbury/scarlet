package com.ewoodbury.scarlet.parquet

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.parquet.internal.{ParquetCompressionCodecs, ParquetFormat, Rle}

class TestDecodeScratch extends AnyFlatSpec with Matchers:

  "ParquetCompressionCodecs.decompressInto" should "round-trip every codec into a reused buffer" in {
    val payload = Array.tabulate(257)(index => (index * 31 % 251).toByte)
    Vector(ParquetFormat.Uncompressed, ParquetFormat.Snappy, ParquetFormat.Zstd).foreach { codec =>
      val compressed = ParquetCompressionCodecs.compress(codec, payload, "test")
      val out = Array.fill(payload.length + 4)(0.toByte)
      ParquetCompressionCodecs.decompressInto(
        codec,
        compressed,
        compressed.length,
        out,
        payload.length,
        "test",
      )
      out.take(payload.length).toVector shouldBe payload.toVector
      out.drop(payload.length).toVector shouldBe Vector.fill(4)(0.toByte)
    }
  }

  it should "refuse an uncompressed length that differs from the header" in {
    val out = Array.fill(4)(0.toByte)
    an[IllegalArgumentException] should be thrownBy
      ParquetCompressionCodecs.decompressInto(
        ParquetFormat.Uncompressed,
        Array[Byte](1, 2),
        2,
        out,
        4,
        "test",
      )
  }

  "Rle.decodeIntsInto" should "match decodeInts across a second reuse of the same array" in {
    val nibbles = Array[Byte](3, 0x10, 0x32, 0x54, 0x76)
    val out = Array.fill(8)(-1)
    Rle.decodeIntsInto(nibbles, 0, 8, 4, out)
    out.toVector shouldBe (0 until 8).toVector
    Rle.decodeIntsInto(nibbles, 0, 5, 4, out)
    out.take(5).toVector shouldBe Vector(0, 1, 2, 3, 4)
  }
