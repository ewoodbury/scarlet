package com.ewoodbury.scarlet.parquet

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.TableCompareOp
import com.ewoodbury.scarlet.core.internal.LikeMatch
import com.ewoodbury.scarlet.parquet.internal.TextEntries

/** A dictionary filtered on its bytes keeps the entries that its strings would keep. */
class TestTextEntries extends AnyFlatSpec with Matchers:

  private val samples: Vector[Array[Byte]] =
    Vector(
      "",
      "a",
      "google",
      "goo",
      "gle",
      "x google.com/search google",
      "caf\u00e9 google",
      "\uD83D\uDE00",
      "\uFFFD",
      "100%",
      "prefix-mid-suffix",
      "mid",
    ).map(_.getBytes(StandardCharsets.UTF_8)) ++
      Vector(
        Array[Byte](0xff.toByte, 'a'.toByte),
        Array[Byte](0xc3.toByte),
        Array[Byte]('a', 0, 0, 0),
      )

  private def page(values: Vector[Array[Byte]]): Array[Byte] =
    val out = new ByteArrayOutputStream
    values.foreach { value =>
      (0 until 4).foreach(b => out.write(value.length >>> (8 * b)))
      out.write(value, 0, value.length)
    }
    out.toByteArray

  private def passes(op: TableCompareOp, value: String, text: String): Boolean = op match
    case TableCompareOp.Eq => value == text
    case TableCompareOp.Ne => value != text
    case TableCompareOp.Lt => value.compareTo(text) < 0
    case TableCompareOp.Le => value.compareTo(text) <= 0
    case TableCompareOp.Gt => value.compareTo(text) > 0
    case TableCompareOp.Ge => value.compareTo(text) >= 0
    case TableCompareOp.Like => LikeMatch.matches(value, text)
    case TableCompareOp.Unlike => !LikeMatch.matches(value, text)

  "a filter on dictionary bytes" should "agree with one on strings" in {
    val texts = Vector(
      "",
      "a",
      "google",
      "\uFFFD",
      "caf\u00e9 google",
      "%",
      "%%",
      "%google%",
      "%goo%gle%",
      "goo%",
      "%gle",
      "%a",
      "a%",
      "prefix%suffix",
      "%mid%",
      "_",
      "g_ogle",
      "%\u00e9%",
      "%\uFFFD%",
      "100%",
    )
    val strings = samples.map(new String(_, StandardCharsets.UTF_8))
    val shared = TextEntries.of(page(samples), samples.length, "here")
    for op <- TableCompareOp.values.toVector; text <- texts do
      withClue(s"$op '$text': ") {
        val expected = strings.map(passes(op, _, text))
        val fresh = TextEntries.of(page(samples), samples.length, "here")
        fresh.matching(op, text).toVector shouldBe expected
        shared.matching(op, text).toVector shouldBe expected
        shared.matching(op, text).toVector shouldBe expected
      }
    shared.all.toVector shouldBe strings
  }

  "an entry" should "be the same string alone and among all" in {
    val entries = TextEntries.of(page(samples), samples.length, "here")
    entries.size shouldBe samples.length
    val alone = entries(5)
    alone shouldBe "x google.com/search google"
    entries.all.lift(5).exists(_ eq alone) shouldBe true
    entries(5) should be theSameInstanceAs alone
  }

  "a damaged page" should "be refused by name" in {
    val whole = page(Vector("abc".getBytes(StandardCharsets.UTF_8)))
    val long = whole.clone()
    long(0) = 9
    val negative = whole.clone()
    negative(3) = 0xff.toByte
    Vector((long, 1), (negative, 1), (whole, 2), (Array.emptyByteArray, 1)).foreach {
      (bytes, count) =>
        val error =
          intercept[IllegalArgumentException](TextEntries.of(bytes, count, "column 'x'"))
        error.getMessage should include("column 'x'")
    }
    TextEntries.of(Array.emptyByteArray, 0, "here").all.length shouldBe 0
  }
