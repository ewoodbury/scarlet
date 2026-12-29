package com.ewoodbury.scarlet.parquet

import java.nio.charset.StandardCharsets.UTF_8

import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.parquet.internal.PageTexts

/** A string kept from earlier in a page is the one its bytes decode to. */
class TestPageTexts extends AnyFlatSpec with Matchers:

  /** One page of `values`, and where each begins. */
  private def paged(values: Vector[Array[Byte]]): (Array[Byte], Vector[Int]) =
    (values.toArray.flatten, values.scanLeft(0)(_ + _.length).dropRight(1))

  "PageTexts" should "decode every value as String does, repeated or not" in {
    val random = new Random(3)
    val texts = new PageTexts
    (1 to 40).foreach { _ =>
      // Values that differ in one byte, at any place, of every short length and some long ones.
      val known = Vector.fill(300) {
        val stem = Array.fill[Byte](random.nextInt(40))('a')
        if stem.nonEmpty then stem(random.nextInt(stem.length)) = ('a' + random.nextInt(4)).toByte
        stem
      } ++ Vector("страница", "é", "漢字かな交じり文", "\u0000", "").map(_.getBytes(UTF_8)) ++
        // Not UTF-8. Two different values may decode to the same text.
        Vector(Array[Byte](-1), Array[Byte](-2), Array[Byte](-61, 40, 97, 98, 99))
      val values = Vector.fill(3000)(known.lift(random.nextInt(known.size))).flatten
      val (page, starts) = paged(values)
      texts.clear()
      starts.zip(values).foreach { (from, bytes) =>
        texts(page, from, bytes.length) shouldBe new String(bytes, UTF_8)
      }
    }
  }

  it should "give a repeated value the same string, and forget it with its page" in {
    val texts = new PageTexts
    val (page, starts) = paged(Vector.fill(2)("http://example.com/a".getBytes(UTF_8)))
    val size = page.length / 2
    val made = starts.map(texts(page, _, size))
    made.lift(0).exists(first => made.lift(1).exists(_ eq first)) shouldBe true
    texts.clear()
    java.util.Arrays.fill(page, 'b'.toByte)
    texts(page, 0, size) shouldBe "b" * size
  }

  it should "refuse a length that leaves the page" in {
    val page = "abcdefghij".getBytes(UTF_8)
    val texts = new PageTexts
    an[IndexOutOfBoundsException] should be thrownBy texts(page, 4, 7)
    an[IndexOutOfBoundsException] should be thrownBy texts(page, 4, -1)
    an[IndexOutOfBoundsException] should be thrownBy texts(page, 4, Int.MaxValue)
  }
