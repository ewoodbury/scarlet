package com.ewoodbury.scarlet.io

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.io.internal.NumberCodecs

/**
 * The fallback boundary of the direct float/double parse in `NumberCodecs` (955): a mantissa under
 * `2^53` and an effective exponent within 22 stay on the direct path, one past either limit falls
 * back to the string parse. Both paths must agree with `java.lang.Double.parseDouble` /
 * `java.lang.Float.parseFloat` bit for bit, on byte spans and char spans alike.
 */
final class TestNumberCodecsFloat_955 extends AnyFlatSpec with Matchers:

  /** Largest mantissa and largest exponent the direct path accepts. */
  private val atBoundary: List[String] = List(
    "9007199254740991", // 2^53 - 1
    "9007199254740991.0", // trailing zero strips back to 2^53 - 1
    "900719925474099.1", // fraction form of 2^53 - 1
    "90071992547409910", // 17 digits, strips one zero to 2^53 - 1
    "1e22",
    "1E22",
    "1e+22",
    "1e-22",
    "100e20", // trailing zeros lift the exponent to 22
    "1000e19",
    "0." + ("0" * 21) + "1", // exponent -22 through the fraction
    "0e999", // a zero mantissa is exact at any exponent
    "-0e999",
  )

  /** One past the largest accepted mantissa or exponent: the string parse takes over. */
  private val onePast: List[String] = List(
    "9007199254740992", // 2^53
    "9007199254740993", // 2^53 + 1
    "90071992547409920", // strips one zero to 2^53
    "900719925474099.2", // fraction form of 2^53
    "9223372036854775807", // Long.MaxValue: fits a Long, past 2^53
    "9223372036854775808", // Long.MaxValue + 1: overflows the mantissa
    "12345678901234567890", // 20 digits: overflows the mantissa
    "1e23",
    "1E23",
    "1e-23",
    "100e21", // trailing zeros lift the exponent to 23
    "1000e20",
    "0." + ("0" * 22) + "1", // exponent -23 through the fraction
    "1e1000",
    "1e9999",
    "1e100001", // exponent text past the written cap
  )

  private def bytesOf(text: String): Array[Byte] =
    ("xx" + text + "yy").getBytes(java.nio.charset.StandardCharsets.UTF_8)

  private def checkDouble(text: String): Unit =
    val bytes = bytesOf(text)
    val from = 2
    val until = 2 + text.getBytes(java.nio.charset.StandardCharsets.UTF_8).length
    java.lang.Double.doubleToLongBits(NumberCodecs.double(bytes, from, until)) shouldBe
      java.lang.Double.doubleToLongBits(java.lang.Double.parseDouble(text))
    java.lang.Double.doubleToLongBits(
      NumberCodecs.double("xx" + text + "yy", 2, 2 + text.length),
    ) shouldBe
      java.lang.Double.doubleToLongBits(java.lang.Double.parseDouble(text))

  private def checkFloat(text: String): Unit =
    val bytes = bytesOf(text)
    val from = 2
    val until = 2 + text.getBytes(java.nio.charset.StandardCharsets.UTF_8).length
    java.lang.Float.floatToIntBits(NumberCodecs.float(bytes, from, until)) shouldBe
      java.lang.Float.floatToIntBits(java.lang.Float.parseFloat(text))
    java.lang.Float.floatToIntBits(
      NumberCodecs.float("xx" + text + "yy", 2, 2 + text.length),
    ) shouldBe
      java.lang.Float.floatToIntBits(java.lang.Float.parseFloat(text))

  "double and float" should "match parseDouble and parseFloat at the direct-path boundary" in {
    atBoundary.foreach(text => checkDouble(text))
    atBoundary.foreach(text => checkFloat(text))
  }

  it should "match parseDouble and parseFloat one past the direct-path boundary" in {
    onePast.foreach(text => checkDouble(text))
    onePast.foreach(text => checkFloat(text))
  }
