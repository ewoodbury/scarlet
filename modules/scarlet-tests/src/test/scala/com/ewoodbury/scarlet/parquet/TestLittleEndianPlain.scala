package com.ewoodbury.scarlet.parquet

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.Cell
import com.ewoodbury.scarlet.parquet.internal.{
  Float32Buffer,
  Float64Buffer,
  Int32Buffer,
  Int64Buffer,
}

/**
 * The bulk all-present PLAIN decode loops: whole-value little-endian loads through a `ByteBuffer`
 * view, and a named refusal when the page claims more bytes than it holds.
 */
class TestLittleEndianPlain extends AnyFlatSpec with Matchers:

  private def intBytes(values: Array[Int]): Array[Byte] =
    val out = new Array[Byte](values.length * 4)
    values.zipWithIndex.foreach { (value, index) =>
      out(index * 4) = (value & 0xff).toByte
      out(index * 4 + 1) = ((value >>> 8) & 0xff).toByte
      out(index * 4 + 2) = ((value >>> 16) & 0xff).toByte
      out(index * 4 + 3) = ((value >>> 24) & 0xff).toByte
    }
    out

  private def longBytes(values: Array[Long]): Array[Byte] =
    Array.tabulate(values.length * 8) { offset =>
      ((values(offset / 8) >>> (8 * (offset % 8))) & 0xffL).toByte
    }

  "the all-present int and long loops" should "decode whole little-endian values" in {
    val ints = new Int32Buffer("id")
    ints.addPlainInts("test", intBytes(Array(1, -2, 300)), 0, 3)
    ints.input.toColumn.cell(0) shouldBe Cell.Int32(1)
    ints.input.toColumn.cell(1) shouldBe Cell.Int32(-2)
    ints.input.toColumn.cell(2) shouldBe Cell.Int32(300)

    val longs = new Int64Buffer("id")
    longs.addPlainLongs("test", longBytes(Array(1L, -2L, 3000000000L)), 0, 3)
    longs.input.toColumn.cell(0) shouldBe Cell.Int64(1L)
    longs.input.toColumn.cell(1) shouldBe Cell.Int64(-2L)
    longs.input.toColumn.cell(2) shouldBe Cell.Int64(3000000000L)
  }

  it should "decode doubles and floats" in {
    val doubles = new Float64Buffer("v")
    doubles.addPlainDoubles("test", longBytes(Array(java.lang.Double.doubleToLongBits(1.5))), 0, 1)
    doubles.input.toColumn.cell(0) shouldBe Cell.Float64(1.5)

    val floats = new Float32Buffer("v")
    floats.addPlainFloats("test", intBytes(Array(java.lang.Float.floatToIntBits(2.5f))), 0, 1)
    floats.input.toColumn.cell(0) shouldBe Cell.Float32(2.5f)
  }

  it should "refuse a truncated plain page with a named error" in {
    val ints = new Int32Buffer("id")
    val failure = intercept[IllegalArgumentException] {
      ints.addPlainInts("test", intBytes(Array(1, 2)), 0, 3)
    }
    failure.getMessage should include("PLAIN page claims 3 value(s) of 4 bytes")
    val doubles = new Float64Buffer("v")
    val doubleFailure = intercept[IllegalArgumentException] {
      doubles.addPlainDoubles("test", longBytes(Array(1L)), 0, 2)
    }
    doubleFailure.getMessage should include("PLAIN page claims 2 value(s) of 8 bytes")
  }

end TestLittleEndianPlain
