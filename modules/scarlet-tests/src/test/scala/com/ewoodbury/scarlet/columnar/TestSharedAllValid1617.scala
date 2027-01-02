package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.Validity

/** Assignment 1617. `allValid` shares one bitmap per capacity. A hole is a copy. */
final class TestSharedAllValid1617 extends AnyFlatSpec with Matchers:

  "allValid" should "share one bitmap and keep it full when except clears a copy" in {
    val hole = 7
    val punched = Validity.except(64, Array(hole), 1)
    val fresh = Validity.allValid(64)
    val again = Validity.allValid(64)
    fresh.words should be theSameInstanceAs (again.words)
    punched.words should not be theSameInstanceAs(fresh.words)
    punched.isValid(hole) shouldBe false
    fresh.isValid(hole) shouldBe true
    again.isValid(hole) shouldBe true
    Validity.countSet(fresh.words, 64) shouldBe 64
    Validity.countSet(punched.words, 64) shouldBe 63
    (0 until 64).foreach { row =>
      if row != hole then punched.isValid(row) shouldBe true
      fresh.isValid(row) shouldBe true
    }
  }

  it should "describe a partial tail and an empty capacity" in {
    val tail = Validity.allValid(65)
    val again = Validity.allValid(65)
    tail.words should be theSameInstanceAs (again.words)
    tail.isValid(64) shouldBe true
    Validity.countSet(tail.words, 65) shouldBe 65
    val empty = Validity.allValid(0)
    empty.capacity shouldBe 0
    empty.words.length shouldBe 0
    empty.anySet(0) shouldBe false
    Validity.allValid(0).words should be theSameInstanceAs (empty.words)
  }

  it should "stay full for a capacity that is not cached" in {
    val kept = Validity.allValid(64)
    (1 to 80).foreach { size =>
      val made = Validity.allValid(size)
      Validity.countSet(made.words, size) shouldBe size
    }
    val again = Validity.allValid(64)
    again.words should be theSameInstanceAs (kept.words)
    Validity.countSet(again.words, 64) shouldBe 64
  }
