package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.Validity

/** Assignment 1600, part 1: the cached `Validity.anySet` answers for every live prefix. */
final class TestValidityAnySet1600 extends AnyFlatSpec with Matchers:

  "anySet" should "be false for an all-null bitmap, true once a row is set" in {
    val empty = Validity.fromWords(new Array[Long](4), 256)
    empty.anySet(0) shouldBe false
    empty.anySet(256) shouldBe false
    empty.anySet(256) shouldBe false
    Validity.allValid(256).anySet(256) shouldBe true
    Validity.allValid(256).anySet(1) shouldBe true
    Validity.pack(10, row => row == 9).anySet(10) shouldBe true
    Validity.pack(10, row => row == 9).anySet(9) shouldBe false
  }

  "anySet" should "ignore bits at and beyond live, for any live asked" in {
    val words = Array(-1L, 0L, 0L, 0L)
    val validity = Validity.fromWords(words, 256)
    validity.anySet(64) shouldBe true
    validity.anySet(65) shouldBe true
    validity.anySet(1) shouldBe true
    validity.anySet(0) shouldBe false
    validity.anySet(64) shouldBe true
  }

  "anySet" should "agree with the raw-array version on the same words" in {
    val words = Array(0L, 1L << 63, -1L, 0L)
    val validity = Validity.fromWords(words.clone(), 256)
    for live <- Vector(0, 1, 63, 64, 65, 128, 129, 256) do
      validity.anySet(live) shouldBe Validity.anySet(words, live)
  }
