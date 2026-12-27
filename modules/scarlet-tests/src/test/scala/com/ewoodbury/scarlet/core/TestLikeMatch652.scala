package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.LikeMatch

class TestLikeMatch652 extends AnyFlatSpec with Matchers:

  "LikeMatch.matcher" should "match empty text only for patterns with no literal segment" in {
    LikeMatch.matcher("")("") shouldBe true
    LikeMatch.matcher("")("x") shouldBe false
    LikeMatch.matcher("%")("") shouldBe true
    LikeMatch.matcher("%%")("") shouldBe true
    LikeMatch.matcher("%")("anything") shouldBe true
    LikeMatch.matcher("a%")("") shouldBe false
    LikeMatch.matcher("%a")("") shouldBe false
  }

  it should "agree with LikeMatch.matches on empty and wildcard-only inputs" in {
    val cases = Seq(
      ("", ""),
      ("", "%"),
      ("", "%%"),
      ("x", ""),
      ("x", "%%"),
      ("abc", "%%"),
      ("", "%a%"),
      ("abc", "%a%"),
    )
    cases.foreach { (text, pattern) =>
      withClue(s"$pattern vs $text") {
        LikeMatch.matcher(pattern)(text) shouldBe LikeMatch.matches(text, pattern)
      }
    }
  }
