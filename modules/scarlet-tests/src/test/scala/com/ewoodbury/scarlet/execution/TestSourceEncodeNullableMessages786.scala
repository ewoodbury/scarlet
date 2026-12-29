package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.ColumnarFallback
import com.ewoodbury.scarlet.core.internal.Partition

/**
 * Assignment 786: the three nullable encoders share one helper. Nulls, all-present, and wrong-kind
 * behavior are pinned by `TestSourceEncodeNullable_730`; this suite pins the rejection messages,
 * which the consolidation must keep byte-for-byte.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.SeqApply",
  ),
)
final class TestSourceEncodeNullableMessages786 extends AnyFlatSpec with Matchers:

  it should "name the expected kind for a wrong-kind long" in {
    val thrown = intercept[ColumnarFallback] {
      SourceEncode.encodeNullableLongs(Seq(Partition(Seq(1L, 2L, "three"))))
    }
    thrown.getMessage shouldBe "columnar long expected a Long, found java.lang.String"
  }

  it should "name the expected kind for a wrong-kind double" in {
    val thrown = intercept[ColumnarFallback] {
      SourceEncode.encodeNullableDoubles(Seq(Partition(Seq(1.0, 2L))))
    }
    thrown.getMessage shouldBe "columnar double expected a Double, found java.lang.Long"
  }

  it should "name the expected kind for a wrong-kind float" in {
    val thrown = intercept[ColumnarFallback] {
      SourceEncode.encodeNullableFloat32s(Seq(Partition(Seq(1.0f, 2.0))))
    }
    thrown.getMessage shouldBe "columnar float expected a Float, found java.lang.Double"
  }
