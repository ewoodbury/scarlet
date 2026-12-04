package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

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
