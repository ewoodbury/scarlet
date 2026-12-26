package com.ewoodbury.scarlet.parquet

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.parquet.internal.{ParquetCompressionCodecs, ParquetFormat}

class TestParquetCompressionCodecs extends AnyFlatSpec with Matchers:

  private val where = "test: row-group 0, column 0"

  private def payload(size: Int): Array[Byte] =
    Array.tabulate(size)(index => ((index * 31 + 7) & 0xff).toByte)

  "decompressInto" should "round-trip every codec into a reused buffer" in {
    val big = payload(4096)
    val small = payload(17)
    val out = new Array[Byte](big.length)
    for codec <- Seq(ParquetFormat.Uncompressed, ParquetFormat.Snappy, ParquetFormat.Zstd) do
      ParquetCompressionCodecs.decompressInto(
        codec,
        ParquetCompressionCodecs.compress(codec, big, where),
        out,
        big.length,
        where,
      )
      out.take(big.length).toVector shouldBe big.toVector
      ParquetCompressionCodecs.decompressInto(
        codec,
        ParquetCompressionCodecs.compress(codec, small, where),
        out,
        small.length,
        where,
      )
      out.take(small.length).toVector shouldBe small.toVector
  }

  it should "match decompress byte for byte" in {
    val data = payload(1024)
    for codec <- Seq(ParquetFormat.Snappy, ParquetFormat.Zstd) do
      val packed = ParquetCompressionCodecs.compress(codec, data, where)
      val out = new Array[Byte](data.length)
      ParquetCompressionCodecs.decompressInto(codec, packed, out, data.length, where)
      out.toVector shouldBe ParquetCompressionCodecs
        .decompress(codec, packed, data.length, where)
        .toVector
  }

  it should "refuse a too-small buffer, a wrong size, and corrupt input" in {
    val data = payload(64)
    val packed = ParquetCompressionCodecs.compress(ParquetFormat.Snappy, data, where)
    assertThrows[IllegalArgumentException] {
      ParquetCompressionCodecs.decompressInto(
        ParquetFormat.Snappy,
        packed,
        new Array[Byte](data.length - 1),
        data.length,
        where,
      )
    }
    assertThrows[IllegalArgumentException] {
      ParquetCompressionCodecs.decompressInto(
        ParquetFormat.Snappy,
        packed,
        new Array[Byte](data.length + 1),
        data.length + 1,
        where,
      )
    }
    assertThrows[IllegalArgumentException] {
      ParquetCompressionCodecs.decompressInto(
        ParquetFormat.Snappy,
        packed.dropRight(3),
        new Array[Byte](data.length),
        data.length,
        where,
      )
    }
  }
