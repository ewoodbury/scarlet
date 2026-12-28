package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.{BatchCodec, ColumnarFallback, Float32Codec}
import com.ewoodbury.scarlet.core.internal.Partition

/**
 * The nullable `SourceEncode` paths build their column in one pass over primitive arrays, keeping
 * a null as a clear validity bit. These tests pin nulls, all-null, no-null, `-0.0`, and a late
 * wrong-kind cell against the decoders that keep nulls.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.IterableOps",
    "org.wartremover.warts.SeqApply",
  ),
)
final class TestSourceEncodeNullable_730 extends AnyFlatSpec with Matchers:

  private def longs(cells: Seq[Any]): Seq[Long] =
    val batch = SourceEncode.encodeNullableLongs(Seq(Partition(cells)))(0)
    BatchCodec.decodeLongsPreservingAbsence(batch, batch.length)

  private def doubles(cells: Seq[Any]): Seq[Double] =
    val batch = SourceEncode.encodeNullableDoubles(Seq(Partition(cells)))(0)
    BatchCodec.decodeFloat64Elements(batch, batch.length)

  private def floats(cells: Seq[Any]): Seq[Float] =
    val batch = SourceEncode.encodeNullableFloat32s(Seq(Partition(cells)))(0)
    Float32Codec.decode(batch, batch.length, preserveNull = true)

  it should "keep nulls in nullable longs" in {
    longs(Seq(1L, null, 3L, null)) shouldBe Seq(1L, null, 3L, null)
    longs(Seq(1L, 2L, 3L)) shouldBe Seq(1L, 2L, 3L)
    longs(Seq(null, null)) shouldBe Seq(null, null)
  }

  it should "keep nulls and -0.0 in nullable doubles" in {
    doubles(Seq(1.5, null, -0.0)) shouldBe Seq(1.5, null, -0.0)
    doubles(Seq(1.0, 2.0)) shouldBe Seq(1.0, 2.0)
    doubles(Seq(null)) shouldBe Seq(null)
  }

  it should "keep nulls in nullable float32s" in {
    floats(Seq(1.5f, null, 3.5f)) shouldBe Seq(1.5f, null, 3.5f)
    floats(Seq(1.0f, 2.0f)) shouldBe Seq(1.0f, 2.0f)
    floats(Seq(null, null)) shouldBe Seq(null, null)
  }

  it should "reject a late wrong-kind cell with ColumnarFallback" in {
    intercept[ColumnarFallback] {
      longs(Seq(1L, 2L, "three"))
    }
    intercept[ColumnarFallback] {
      doubles(Seq(1.0, 2L))
    }
    intercept[ColumnarFallback] {
      floats(Seq(1.0f, 2.0))
    }
  }
