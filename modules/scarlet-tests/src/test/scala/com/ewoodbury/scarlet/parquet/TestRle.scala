package com.ewoodbury.scarlet.parquet

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.parquet.internal.Rle

class TestRle extends AnyFlatSpec with Matchers:

  "Rle.decodeInts" should "decode bit-packed runs across byte boundaries and truncation" in {
    val nibbles = Array[Byte](3, 0x10, 0x32, 0x54, 0x76)
    Rle.decodeInts(nibbles, 0, 8, 4).toVector shouldBe (0 until 8).toVector
    Rle.decodeInts(nibbles, 0, 5, 4).toVector shouldBe Vector(0, 1, 2, 3, 4)
  }

  it should "decode an eight-byte refill run and a following RLE run" in {
    val words = Array[Byte](
      3, 1, 0, 2, 0, 3, 0, 4, 0, 5, 0, 6, 0, 7, 0, 8, 0, 6, 9, 0,
    )
    Rle.decodeInts(words, 0, 8, 16).toVector shouldBe (1 to 8).toVector
    Rle.decodeInts(words, 0, 11, 16).toVector shouldBe (1 to 8).toVector ++ Vector(9, 9, 9)
  }

  it should "match a bit-packed encoder for every bit width 0 to 32" in {
    def packed(values: Vector[Int], bitWidth: Int): Array[Byte] =
      val groups = (values.size + 7) / 8
      val header = (groups << 1) | 1
      val bits = values.flatMap(value => (0 until bitWidth).map(shift => (value >>> shift) & 1))
      val body = bits
        .grouped(8)
        .map { chunk =>
          chunk.zipWithIndex
            .foldLeft(0) { case (acc, (bitValue, at)) => acc | (bitValue << at) }
            .toByte
        }
        .toArray
      Array(header.toByte) ++ body

    (0 to 32).foreach { bitWidth =>
      val mask = if bitWidth == 32 then -1 else (1 << bitWidth) - 1
      val values = (0 until 24).map(i => (i * 7 + 3) & mask).toVector
      Rle.decodeInts(packed(values, bitWidth), 0, values.size, bitWidth).toVector shouldBe values
      Rle.decodeInts(packed(values, bitWidth), 0, 10, bitWidth).toVector shouldBe values.take(10)
    }
  }

  it should "decode a bit-packed run after an RLE run" in {
    val rlePart = Rle.encode(Array.fill(6)(5), 4)
    val packedPart = Array[Byte](3, 0x10, 0x32, 0x54, 0x76)
    Rle.decodeInts(rlePart ++ packedPart, 0, 14, 4).toVector shouldBe
      Vector.fill(6)(5) ++ (0 until 8).toVector
  }
