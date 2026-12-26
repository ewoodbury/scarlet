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

  "Rle.decodeIntsInto" should "fill the first count slots and leave the rest untouched" in {
    val nibbles = Array[Byte](3, 0x10, 0x32, 0x54, 0x76)
    val out = Array.fill(10)(-1)
    Rle.decodeIntsInto(nibbles, 0, 8, 4, out)
    out.toVector shouldBe (0 until 8).toVector ++ Vector(-1, -1)
  }

  it should "decode an eight-byte refill run and a following RLE run" in {
    val words = Array[Byte](
      3, 1, 0, 2, 0, 3, 0, 4, 0, 5, 0, 6, 0, 7, 0, 8, 0, 6, 9, 0,
    )
    Rle.decodeInts(words, 0, 8, 16).toVector shouldBe (1 to 8).toVector
    Rle.decodeInts(words, 0, 11, 16).toVector shouldBe (1 to 8).toVector ++ Vector(9, 9, 9)
  }
