package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.LikeMatch

class TestLikeMatch extends AnyFlatSpec with Matchers:

  "LikeMatch" should "match prefix, suffix, and contains patterns" in {
    LikeMatch.matches("hello world", "hello%") shouldBe true
    LikeMatch.matches("hello world", "%world") shouldBe true
    LikeMatch.matches("hello world", "%lo wo%") shouldBe true
    LikeMatch.matches("hello world", "hello%mars") shouldBe false
    LikeMatch.matches("hello", "hell%") shouldBe true
    LikeMatch.matches("hell", "hello%") shouldBe false
  }

  it should "treat % alone as matching everything and empty pattern as matching only empty" in {
    LikeMatch.matches("", "%") shouldBe true
    LikeMatch.matches("anything", "%") shouldBe true
    LikeMatch.matches("", "") shouldBe true
    LikeMatch.matches("x", "") shouldBe false
  }

  it should "match _ as exactly one UTF-16 code unit" in {
    LikeMatch.matches("abc", "a_c") shouldBe true
    LikeMatch.matches("ac", "a_c") shouldBe false
    LikeMatch.matches("abbc", "a_c") shouldBe false
    LikeMatch.matches("a\uD83D\uDE00c", "a__c") shouldBe true
    LikeMatch.matches("a\uD83D\uDE00c", "a_c") shouldBe false
  }

  it should "match non-ASCII text by code unit" in {
    LikeMatch.matches("café", "caf%") shouldBe true
    LikeMatch.matches("café", "caf_") shouldBe true
    LikeMatch.matches("café", "cafe") shouldBe false
    LikeMatch.matches("e\u0301clair", "é%") shouldBe false
  }

  it should "agree between matches and matcher on the same inputs" in {
    val cases = Seq(
      ("hello world", "hello%"),
      ("hello world", "%world"),
      ("hello world", "%lo wo%"),
      ("abc", "a_c"),
      ("", "%"),
      ("", ""),
      ("café", "caf_"),
      ("x", "y%z"),
    )
    cases.foreach { (text, pattern) =>
      LikeMatch.matcher(pattern)(text) shouldBe LikeMatch.matches(text, pattern)
    }
  }
