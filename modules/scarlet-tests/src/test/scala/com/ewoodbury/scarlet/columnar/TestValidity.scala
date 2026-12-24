package com.ewoodbury.scarlet.columnar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

class TestValidity extends AnyFlatSpec with Matchers:

  "countSet" should "count a partial tail word and ignore bits at live and beyond" in {
    val words = Validity.allocate(128)
    Validity.setBit(words, 0)
    Validity.setBit(words, 63)
    Validity.setBit(words, 64)
    Validity.setBit(words, 69)
    Validity.setBit(words, 70)
    Validity.setBit(words, 127)
    Validity.countSet(words, 0) shouldBe 0
    Validity.countSet(words, 64) shouldBe 2
    Validity.countSet(words, 70) shouldBe 4
    Validity.countSet(words, 71) shouldBe 5
  }

  "pack" should "pack all-present, all-absent, and mixed flags at word boundaries" in {
    val all = Validity.pack(130, _ => true)
    (0 until 130).foreach(row => all.isValid(row) shouldBe true)
    all.words(2) shouldBe ((1L << 2) - 1L)
    val none = Validity.pack(130, _ => false)
    (0 until 130).foreach(row => none.isValid(row) shouldBe false)
    none.words.forall(_ == 0L) shouldBe true
    val flags = Array.tabulate(130) { row =>
      row == 0 || row == 63 || row == 64 || row == 65 || row == 129
    }
    val mixed = Validity.pack(130, row => flags(row))
    val packed = Validity.packed(flags)
    (0 until 130).foreach { row =>
      mixed.isValid(row) shouldBe flags(row)
      packed.isValid(row) shouldBe flags(row)
    }
    Validity.countSet(mixed.words, 130) shouldBe 5
    Validity.countSet(packed.words, 130) shouldBe 5
    Validity.pack(0, _ => true).words shouldBe empty
  }

  it should "count a full word of set bits" in {
    val validity = Validity.allValid(64)
    Validity.countSet(validity.words, 64) shouldBe 64
    Validity.countSet(validity.words, 63) shouldBe 63
  }
