package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.DictUtf8Column

/** First-seen dictionary codes stay stable when the intern hash strides long text. */
class TestDictUtf8Intern extends AnyFlatSpec with Matchers:

  "dictionary intern" should "reuse a code for the same text and keep first-seen order" in {
    val words = DictUtf8Column.Words.empty
    val alpha = words.intern("alpha")
    words.intern("alpha") shouldBe alpha
    words.intern(new String("alpha")) shouldBe alpha
    val beta = words.intern("alpha-beta")
    val marked = words.intern("alpha-beta!")
    alpha shouldBe 0
    beta shouldBe 1
    marked shouldBe 2
    words.toArray.toVector shouldBe Vector("alpha", "alpha-beta", "alpha-beta!")
  }

  it should "tell apart long strings that differ only between stride samples" in {
    val words = DictUtf8Column.Words.empty
    val base = "0123456789abcdefghij"
    val skipped = "0X23456789abcdefghij"
    val tail = "0123456789abcdefghiZ"
    base.length shouldBe 20
    words.intern(base) shouldBe 0
    words.intern(skipped) shouldBe 1
    words.intern(tail) shouldBe 2
    words.intern(new String(base)) shouldBe 0
    words.toArray.toVector shouldBe Vector(base, skipped, tail)
  }

  it should "keep codes stable across a slot growth" in {
    val words = DictUtf8Column.Words.empty
    val texts = Array.tabulate(1000) { row =>
      "row-" + row.toString + "-furiously regular packages sleep"
    }
    val codes = texts.map(words.intern)
    codes.zipWithIndex.foreach { (code, row) =>
      code shouldBe row
      words.intern(new String(texts(row))) shouldBe code
    }
    words.toArray.length shouldBe texts.length
  }
