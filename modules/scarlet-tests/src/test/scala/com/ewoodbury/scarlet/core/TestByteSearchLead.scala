package com.ewoodbury.scarlet.core

import java.nio.charset.StandardCharsets

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.{ByteSearch, LikeMatch}

/** [[ByteSearch]] against a one-byte-at-a-time search, and `LIKE` on bytes against `LIKE` text. */
@SuppressWarnings(
  Array("org.wartremover.warts.SeqApply", "org.wartremover.warts.IterableOps"),
)
class TestByteSearchLead extends AnyFlatSpec with Matchers:

  private def naive(bytes: Array[Byte], from: Int, last: Int, literal: String): Int =
    (from to last)
      .find(at => literal.indices.forall(i => (bytes(at + i) & 0xff) == literal.charAt(i)))
      .getOrElse(-1)

  "ByteSearch.indexOf" should "agree with a plain search at every length, start, and end" in {
    val random = new scala.util.Random(7)
    for
      size <- 1 to 40
      width <- 1 to math.min(size, 11)
      _ <- 1 to 6
    do
      // Few letters, so partial matches and matches past the window end are common.
      val bytes = Array.fill(size)(('a' + random.nextInt(2)).toByte)
      val literal =
        if random.nextBoolean() then
          val at = random.nextInt(size - width + 1)
          new String(bytes, at, width, StandardCharsets.US_ASCII)
        else Seq.fill(width)(('a' + random.nextInt(2)).toChar).mkString
      val from = random.nextInt(size - width + 1)
      val last = from + random.nextInt(size - width + 1 - from)
      ByteSearch.indexOf(bytes, from, last, literal, 0, width) shouldBe
        naive(bytes, from, last, literal)
  }

  it should "not take a neighbor of the byte for a match" in {
    // 0x01 above a zero difference is the borrow case of the word test.
    val bytes = "abababcbcbab`a`b".getBytes(StandardCharsets.US_ASCII)
    for literal <- Seq("a", "b", "c", "`", "ab", "bc", "cb", "a`b", "zz"); from <- bytes.indices
    do
      val last = bytes.length - literal.length
      ByteSearch.indexOf(bytes, from, last, literal, 0, literal.length) shouldBe
        naive(bytes, from, last, literal)
  }

  "LIKE on bytes" should "agree with LIKE on the decoded text" in {
    val random = new scala.util.Random(11)
    val letters = Vector("a", "b", "é", "%", "日", "ab")
    val patterns =
      Vector(
        "%ab%",
        "a%",
        "%b",
        "%a%b%",
        "a%a",
        "%ab%ab%",
        "%",
        "",
        "ab",
        "%b%a",
        "%aab%",
        "a%b%a",
      )
    for _ <- 1 to 4000 do
      val text = Seq.fill(random.nextInt(24))(letters(random.nextInt(letters.size))).mkString
      val padded = ("ab" + text + "ab").getBytes(StandardCharsets.UTF_8)
      val length = text.getBytes(StandardCharsets.UTF_8).length
      patterns.foreach { pattern =>
        val expected = LikeMatch.matcher(pattern)(text)
        LikeMatch.matches(text, pattern) shouldBe expected
        LikeMatch.matchesUtf8(padded, 2, length, pattern) shouldBe expected
      }
  }
