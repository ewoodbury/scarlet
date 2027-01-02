package com.ewoodbury.scarlet.parquet.internal

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class TestXxHash64 extends AnyFlatSpec with Matchers:

  "XXH64 of the empty input" should "match the spec vector" in {
    XxHash64.hash(Array.empty) shouldBe 0xEF46DB3751D8E999L
  }

  "XXH64 of \"a\"" should "match the spec vector" in {
    XxHash64.hash("a".getBytes("UTF-8")) shouldBe 0xD24EC4F1A98C6E5BL
  }

  "XXH64 of \"abc\"" should "match the spec vector" in {
    XxHash64.hash("abc".getBytes("UTF-8")) shouldBe 0x44BC2CF5AD77099AL
  }

  "XXH64 of a 40-byte input" should "match the spec vector" in {
    XxHash64.hash("Nobody inspects the spammish repetition".getBytes("UTF-8")) shouldBe
      0x3E9A5D6C2B0D9E9AL
  }
