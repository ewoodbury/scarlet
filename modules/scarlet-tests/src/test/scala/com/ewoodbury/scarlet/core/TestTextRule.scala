package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.{TextRule, TextTrim}

class TestTextRule extends AnyFlatSpec with Matchers:

  "upper" should "map ASCII and send ß to ẞ" in {
    TextRule.upper("AbC") shouldBe "ABC"
    TextRule.upper("") shouldBe ""
    TextRule.upper("straße") shouldBe "STRA\u1e9eE"
    TextRule.upper("ß") shouldBe "\u1e9e"
  }

  "lower" should "map ASCII and drop the dot on İ" in {
    TextRule.lower("AbC") shouldBe "abc"
    TextRule.lower("İ") shouldBe "i"
    TextRule.lower("Å") shouldBe "å"
  }

  "trim" should "drop Unicode space separators but keep a tab" in {
    TextRule.trim("  hi  ", TextTrim.Both) shouldBe "hi"
    TextRule.trim("  hi  ", TextTrim.Leading) shouldBe "hi  "
    TextRule.trim("  hi  ", TextTrim.Trailing) shouldBe "  hi"
    TextRule.trim("\u00a0hi\u00a0", TextTrim.Both) shouldBe "hi"
    TextRule.trim("\thi\t", TextTrim.Both) shouldBe "\thi\t"
    TextRule.trim("\u3000hi\u3000", TextTrim.Both) shouldBe "hi"
  }

  it should "drop a listed set of code points" in {
    TextRule.trim("xxhiyy", TextTrim.Both, "xy") shouldBe "hi"
    TextRule.trim("xxhi", TextTrim.Leading, "x") shouldBe "hi"
    TextRule.trim("hiyy", TextTrim.Trailing, "y") shouldBe "hi"
    TextRule.trim("xxhixx", TextTrim.Both, "") shouldBe "xxhixx"
    TextRule.trim("ababacababa", TextTrim.Both, "ab") shouldBe "c"
  }

  "left" should "take units from the start, and a negative count drop from the end" in {
    TextRule.left("hello", 2) shouldBe "he"
    TextRule.left("hello", 0) shouldBe ""
    TextRule.left("hello", 10) shouldBe "hello"
    TextRule.left("hello", -1) shouldBe "hell"
    TextRule.left("hello", -5) shouldBe ""
    TextRule.left("straße", 3) shouldBe "str"
    TextRule.left("e\u0301", 1) shouldBe "e"
  }

  "right" should "take units from the end, and a negative count drop from the start" in {
    TextRule.right("hello", 2) shouldBe "lo"
    TextRule.right("hello", 0) shouldBe ""
    TextRule.right("hello", 10) shouldBe "hello"
    TextRule.right("hello", -1) shouldBe "ello"
    TextRule.right("hello", -5) shouldBe ""
    TextRule.right("straße", 3) shouldBe "aße"
    TextRule.right("e\u0301", 1) shouldBe "\u0301"
  }

  "startsWith" should "match a prefix, including empty, and stay case-sensitive" in {
    TextRule.startsWith("hello", "he") shouldBe true
    TextRule.startsWith("hello", "HE") shouldBe false
    TextRule.startsWith("hello", "") shouldBe true
    TextRule.startsWith("hello", "hello") shouldBe true
    TextRule.startsWith("hello", "hello!") shouldBe false
    TextRule.startsWith("hello", "%he") shouldBe false
    TextRule.startsWith("straße", "str") shouldBe true
    TextRule.startsWith("e\u0301x", "e") shouldBe true
  }

  "endsWith" should "match a suffix, including empty, and stay case-sensitive" in {
    TextRule.endsWith("hello", "lo") shouldBe true
    TextRule.endsWith("hello", "LO") shouldBe false
    TextRule.endsWith("hello", "") shouldBe true
    TextRule.endsWith("hello", "hello") shouldBe true
    TextRule.endsWith("hello", "xhello") shouldBe false
    TextRule.endsWith("hello", "lo_") shouldBe false
    TextRule.endsWith("straße", "ße") shouldBe true
    TextRule.endsWith("e\u0301", "\u0301") shouldBe true
  }

  "contains" should "match a substring, including empty, and stay case-sensitive" in {
    TextRule.contains("hello", "ell") shouldBe true
    TextRule.contains("hello", "EL") shouldBe false
    TextRule.contains("hello", "") shouldBe true
    TextRule.contains("hello", "hello") shouldBe true
    TextRule.contains("hello", "hello!") shouldBe false
    TextRule.contains("hello", "%ll") shouldBe false
    TextRule.contains("straße", "ß") shouldBe true
    TextRule.contains("e\u0301x", "\u0301") shouldBe true
    TextRule.contains("\uD83D\uDE00x", "\uD83D\uDE00") shouldBe true
  }

  "position" should "return a 1-based start, or 0 when the needle is missing" in {
    TextRule.position("hello", "ll") shouldBe 3
    TextRule.position("hello", "") shouldBe 1
    TextRule.position("hello", "z") shouldBe 0
    TextRule.position("hello", "HE") shouldBe 0
    TextRule.position("hello", "hello") shouldBe 1
    TextRule.position("straße", "ß") shouldBe 5
    TextRule.position("e\u0301x", "\u0301") shouldBe 2
  }

  "replace" should "substitute non-overlapping matches and leave an empty search unchanged" in {
    TextRule.replace("hello", "l", "L") shouldBe "heLLo"
    TextRule.replace("hello", "ll", "L") shouldBe "heLo"
    TextRule.replace("hello", "l", "") shouldBe "heo"
    TextRule.replace("hello", "", "X") shouldBe "hello"
    TextRule.replace("hello", "z", "x") shouldBe "hello"
    TextRule.replace("hello", "L", "x") shouldBe "hello"
    TextRule.replace("aaa", "aa", "b") shouldBe "ba"
    TextRule.replace("aaaa", "aa", "b") shouldBe "bb"
    TextRule.replace("straße", "ß", "ss") shouldBe "strasse"
    TextRule.replace("e\u0301x", "\u0301", "") shouldBe "ex"
  }

  "repeat" should "concatenate a positive count and treat a non-positive count as empty" in {
    TextRule.repeat("ab", 3L) shouldBe "ababab"
    TextRule.repeat("ab", 1L) shouldBe "ab"
    TextRule.repeat("ab", 0L) shouldBe ""
    TextRule.repeat("ab", -1L) shouldBe ""
    TextRule.repeat("", 3L) shouldBe ""
    TextRule.repeat("ß", 2L) shouldBe "ßß"
    TextRule.repeat("e\u0301", 2L) shouldBe "e\u0301e\u0301"
    val thrown = intercept[IllegalArgumentException] {
      val _ = TextRule.repeat("ab", 2147483647L)
    }
    thrown.getMessage should include("repeat count of 2147483647")
  }

  "reverse" should "reverse grapheme clusters and keep a combining mark with its base" in {
    TextRule.reverse("hello") shouldBe "olleh"
    TextRule.reverse("") shouldBe ""
    TextRule.reverse("a") shouldBe "a"
    TextRule.reverse("straße") shouldBe "eßarts"
    TextRule.reverse("e\u0301") shouldBe "e\u0301"
    TextRule.reverse("a\u0301b") shouldBe "ba\u0301"
    TextRule.reverse("\uD83D\uDE00x") shouldBe "x\uD83D\uDE00"
  }

  "lpad and rpad" should "pad or truncate by Unicode code point and treat a non-positive width as empty" in {
    TextRule.lpad("hi", 5, "x") shouldBe "xxxhi"
    TextRule.rpad("hi", 5, "x") shouldBe "hixxx"
    TextRule.lpad("hi", 1, "x") shouldBe "h"
    TextRule.rpad("hello", 3, "x") shouldBe "hel"
    TextRule.lpad("hi", 0, "x") shouldBe ""
    TextRule.lpad("hi", -1, "x") shouldBe ""
    TextRule.lpad("hi", 6, "ab") shouldBe "ababhi"
    TextRule.rpad("hi", 7, "ab") shouldBe "hiababa"
    TextRule.lpad("straße", 8, ".") shouldBe "..straße"
    TextRule.lpad("straße", 4, ".") shouldBe "stra"
    TextRule.rpad("straße", 4, ".") shouldBe "stra"
    TextRule.lpad("e\u0301", 3, ".") shouldBe ".e\u0301"
    TextRule.lpad("hi", 5, "e\u0301") shouldBe "e\u0301ehi"
    TextRule.lpad("\uD83D\uDE00", 3, ".") shouldBe "..\uD83D\uDE00"
    TextRule.lpad("x", 4, "\uD83D\uDE00") shouldBe "\uD83D\uDE00\uD83D\uDE00\uD83D\uDE00x"
    TextRule.lpad("hello", 5, "") shouldBe "hello"
    TextRule.lpad("hello", 3, "") shouldBe "hel"
    val left = intercept[IllegalArgumentException] {
      val _ = TextRule.lpad("hi", 5, "")
    }
    left.getMessage should include("Insufficient padding in LPAD")
    val right = intercept[IllegalArgumentException] {
      val _ = TextRule.rpad("hi", 5, "")
    }
    right.getMessage should include("Insufficient padding in RPAD")
  }

  "concatWs" should "join present strings with a separator and treat an empty list as empty" in {
    TextRule.concatWs(",", Seq("a", "b")) shouldBe "a,b"
    TextRule.concatWs(",", Seq("a")) shouldBe "a"
    TextRule.concatWs(",", Seq.empty) shouldBe ""
    TextRule.concatWs("::", Seq("a", "", "b")) shouldBe "a::::b"
    TextRule.concatWs("", Seq("x", "z")) shouldBe "xz"
  }

  "translate" should "map code points, keep the first from mapping, and treat an empty from as identity" in {
    TextRule.translate("hello", "el", "XY") shouldBe "hXYYo"
    TextRule.translate("hello", "el", "X") shouldBe "hXo"
    TextRule.translate("hello", "el", "XYZ") shouldBe "hXYYo"
    TextRule.translate("hello", "", "X") shouldBe "hello"
    TextRule.translate("straße", "ß", "ss") shouldBe "strase"
    TextRule.translate("e\u0301x", "\u0301", "!") shouldBe "e!x"
    TextRule.translate("aaa", "aa", "XY") shouldBe "XXX"
    TextRule.translate("hello", "ll", "XY") shouldBe "heXXo"
    TextRule.translate("\uD83D\uDE00x", "\uD83D\uDE00", "Y") shouldBe "Yx"
    TextRule.translate("aaa", "a", "") shouldBe ""
  }

  "ascii and chr" should "read or emit a Unicode code point and name an invalid code" in {
    TextRule.ascii("A") shouldBe 65
    TextRule.ascii("") shouldBe 0
    TextRule.ascii("AB") shouldBe 65
    TextRule.ascii("straße") shouldBe 115
    TextRule.ascii("\uD83D\uDE00") shouldBe 128512
    TextRule.ascii("e\u0301") shouldBe 101
    TextRule.chr(65) shouldBe "A"
    TextRule.chr(0) shouldBe "\u0000"
    TextRule.chr(10) shouldBe "\n"
    TextRule.chr(223) shouldBe "ß"
    TextRule.chr(128512) shouldBe "\uD83D\uDE00"
    TextRule.chr(1114111) shouldBe "\uDBFF\uDFFF"
    val negative = intercept[IllegalArgumentException] {
      val _ = TextRule.chr(-1)
    }
    negative.getMessage should include("Invalid UTF8 Codepoint -1")
    val over = intercept[IllegalArgumentException] {
      val _ = TextRule.chr(1114112)
    }
    over.getMessage should include("Invalid UTF8 Codepoint 1114112")
    val surrogate = intercept[IllegalArgumentException] {
      val _ = TextRule.chr(0xd800)
    }
    surrogate.getMessage should include("Invalid UTF8 Codepoint 55296")
  }

  "splitPart" should "take a 1-based part, count from the end, and split an empty delimiter by code point" in {
    TextRule.splitPart("a-b-c", "-", 1L) shouldBe "a"
    TextRule.splitPart("a-b-c", "-", 2L) shouldBe "b"
    TextRule.splitPart("a-b-c", "-", 3L) shouldBe "c"
    TextRule.splitPart("a-b-c", "-", 4L) shouldBe ""
    TextRule.splitPart("a-b-c", "-", 0L) shouldBe ""
    TextRule.splitPart("a-b-c", "-", -1L) shouldBe "c"
    TextRule.splitPart("a-b-c", "-", -4L) shouldBe ""
    TextRule.splitPart("a--b", "-", 2L) shouldBe ""
    TextRule.splitPart("aaa", "aa", 1L) shouldBe ""
    TextRule.splitPart("aaa", "aa", 2L) shouldBe "a"
    TextRule.splitPart("-a-", "-", 1L) shouldBe ""
    TextRule.splitPart("-a-", "-", 3L) shouldBe ""
    TextRule.splitPart("abc", "", 2L) shouldBe "b"
    TextRule.splitPart("e\u0301x", "", 2L) shouldBe "\u0301"
    TextRule.splitPart("\uD83D\uDE00x", "", 1L) shouldBe "\uD83D\uDE00"
    TextRule.splitPart("", "-", 1L) shouldBe ""
    TextRule.splitPart("a-b-c", "-", 10000000000L) shouldBe ""
    TextRule.splitPart("hello", "l", -1L) shouldBe "o"
    TextRule.splitPart("a||b||c", "||", 2L) shouldBe "b"
    TextRule.splitPart("stra\u00dfe-x", "\u00df", 1L) shouldBe "stra"
    TextRule.splitPart("-a-", "-", -1L) shouldBe ""
    TextRule.splitPart("-a-", "-", -2L) shouldBe "a"
    TextRule.splitPart("-a-", "-", -3L) shouldBe ""
    TextRule.splitPart("-a-", "-", -4L) shouldBe ""
    TextRule.splitPart("a-b-c", "-", Long.MinValue) shouldBe ""
    TextRule.splitPart("a-b-c", "-", Long.MaxValue) shouldBe ""
    TextRule.splitPart("--", "-", -2L) shouldBe ""
    TextRule.splitPart("--", "-", -3L) shouldBe ""
  }
