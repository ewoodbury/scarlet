package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.DecimalFast
import com.ewoodbury.scarlet.core.internal.DecimalRules

/** Assignment 1599 part 5: narrow decimal to double keeps the exact double bits. */
@SuppressWarnings(Array("org.wartremover.warts.All"))
final class TestDecimalFast1599 extends AnyFlatSpec with Matchers:

  private def same(unscaled: Long, scale: Int): Unit =
    val got = java.lang.Double.doubleToRawLongBits(DecimalFast.toDouble(unscaled, scale))
    val want = java.lang.Double.doubleToRawLongBits(DecimalRules.toDouble(unscaled, scale))
    got shouldBe want

  "narrow decimal to double" should "match the exact conversion around 2^53 and all scales" in {
    val edges = Vector(
      0L,
      1L,
      -1L,
      1L << 53,
      -(1L << 53),
      (1L << 53) + 1L,
      -((1L << 53) + 1L),
      Long.MaxValue,
      Long.MinValue,
      123456789012345678L,
      -123456789012345678L,
    )
    (0 to DecimalRules.MaxPrecision).foreach { scale =>
      edges.foreach(value => withClue(s"$value e-$scale")(same(value, scale)))
    }
  }

  it should "match on deterministic random values" in {
    val random = new java.util.Random(1599L)
    var at = 0
    while at < 50000 do
      val value = random.nextLong()
      val scale = random.nextInt(DecimalRules.MaxPrecision + 1)
      withClue(s"$value e-$scale")(same(value, scale))
      at += 1
  }
