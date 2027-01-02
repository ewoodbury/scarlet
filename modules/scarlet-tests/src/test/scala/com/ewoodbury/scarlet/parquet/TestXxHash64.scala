package com.ewoodbury.scarlet.parquet.internal

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class TestXxHash64 extends AnyFlatSpec with Matchers:

  "XXH64 of the empty input" should "match the spec vector" in {
    XxHash64.hash(Array.empty) shouldBe 0xef46db3751d8e999L
  }

  "XXH64 of \"a\"" should "match the spec vector" in {
    XxHash64.hash("a".getBytes("UTF-8")) shouldBe 0xd24ec4f1a98c6e5bL
  }

  "XXH64 of \"abc\"" should "match the spec vector" in {
    XxHash64.hash("abc".getBytes("UTF-8")) shouldBe 0x44bc2cf5ad770999L
  }

  "XXH64 of a 40-byte input" should "match the spec vector" in {
    XxHash64.hash("Nobody inspects the spammish repetition".getBytes("UTF-8")) shouldBe
      java.lang.Long.parseUnsignedLong("fbcea83c8a378bf1", 16)
  }
