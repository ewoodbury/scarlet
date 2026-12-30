package com.ewoodbury.scarlet.io

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.io.internal.NumberCodecs

/**
 * `NumberCodecs` float and double spans parse directly from the span for plain decimals and fall
 * back to the string parse for everything else. Both paths must agree with
 * `java.lang.Double.parseDouble` / `java.lang.Float.parseFloat` bit for bit, including special
 * spellings, overflow, underflow, and the exception type and message for invalid text.
 */
final class TestNumberCodecsFloat_767 extends AnyFlatSpec with Matchers:

  private val ordinary: List[String] = List(
    "0",
    "1",
    "-1",
    "+1",
    "19.99",
    "0.1",
    "3.141592653589793",
    "123456.789",
    "1e10",
    "1e22",
    "1E22",
    "1e-22",
    "2.5e-3",
    "-0.0",
    "0.0",
    ".5",
    "5.",
    "007",
    "1.2300",
    "1e+5",
    "1e-5",
    "9007199254740991",
    "9007199254740992",
    "1e23",
    "1e308",
    "1e309",
    "1e-320",
    "1e-330",
    "-1e309",
    "0e999",
    "-0e999",
    "0.000",
    "123456789012345678901234567890",
    "1.0000000000000002",
    "2.2250738585072014e-308",
    "5e-324",
    "0.30000000000000004",
    "16777216",
    "16777217",
    "1.17549435e-38",
    "3.4028235e38",
    "3.4028236e38",
    "1e-45",
    "1e-46",
  )

  private val spellings: List[String] = List(
    " 1.5",
    "1.5 ",
    "  -2.5e3  ",
    "\t1.0",
    "NaN",
    "+NaN",
    "-NaN",
    "Infinity",
    "+Infinity",
    "-Infinity",
    "1.0d",
    "1.0f",
    "0x1.8p1",
    "0x1p-2",
  )

  private val invalid: List[String] = List(
    "",
    "+",
    "-",
    ".",
    "1e",
    "1e+",
    "e3",
    "abc",
    "1.2.3",
    "12a",
    "--1",
    "1_000",
    "1,5",
    "inf",
    "nan",
    "1 5",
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

  private def checkInvalid(text: String): Unit =
    val expectedDouble = intercept[NumberFormatException] {
      java.lang.Double.parseDouble(text)
    }
    val expectedFloat = intercept[NumberFormatException] {
      java.lang.Float.parseFloat(text)
    }
    val bytes = bytesOf(text)
    val from = 2
    val until = 2 + text.getBytes(java.nio.charset.StandardCharsets.UTF_8).length
    val thrownDouble = intercept[NumberFormatException] {
      NumberCodecs.double(bytes, from, until)
    }
    thrownDouble.getClass shouldBe expectedDouble.getClass
    thrownDouble.getMessage shouldBe expectedDouble.getMessage
    val thrownFloat = intercept[NumberFormatException] {
      NumberCodecs.float(bytes, from, until)
    }
    thrownFloat.getClass shouldBe expectedFloat.getClass
    thrownFloat.getMessage shouldBe expectedFloat.getMessage
    val thrownLineDouble = intercept[NumberFormatException] {
      NumberCodecs.double("xx" + text + "yy", 2, 2 + text.length)
    }
    thrownLineDouble.getMessage shouldBe expectedDouble.getMessage
    val thrownLineFloat = intercept[NumberFormatException] {
      NumberCodecs.float("xx" + text + "yy", 2, 2 + text.length)
    }
    thrownLineFloat.getMessage shouldBe expectedFloat.getMessage

  "double and float" should "match parseDouble and parseFloat for ordinary decimals" in {
    ordinary.foreach(text => checkDouble(text))
    ordinary.foreach(text => checkFloat(text))
  }

  it should "match for whitespace and special spellings" in {
    spellings.foreach(text => checkDouble(text))
    spellings.foreach(text => checkFloat(text))
  }

  it should "refuse invalid text with the same exception and message" in {
    invalid.foreach(text => checkInvalid(text))
  }
