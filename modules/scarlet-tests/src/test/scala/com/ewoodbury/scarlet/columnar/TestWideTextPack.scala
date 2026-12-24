package com.ewoodbury.scarlet.columnar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{HostText, TextRule}

class TestWideTextPack extends AnyFlatSpec with Matchers:

  "copyPrefix" should "keep a packed prefix and alias a bitmap that is already that size" in {
    val source = Validity.pack(10, row => row != 3 && row != 8)
    val same = Validity.copyPrefix(source, 10)
    same should be theSameInstanceAs source
    val prefix = Validity.copyPrefix(source, 6)
    prefix.capacity shouldBe 6
    (0 until 6).foreach { row =>
      prefix.isValid(row) shouldBe source.isValid(row)
    }
    val dense = Validity.copyPrefix(Validity.allValid(10), 4)
    dense.capacity shouldBe 4
    (0 until 4).foreach { row =>
      dense.isValid(row) shouldBe true
    }
  }

  "length" should "copy a wider dictionary's packed prefix and keep a null" in {
    val texts = wideTexts
    val lengths = WideText.length(texts, Live)
    lengths.length shouldBe Live
    lengths.validity.capacity shouldBe Live
    expectLengths(texts, lengths, Live)
    val dense = DictUtf8Column.of(dictionary, codes, Validity.allValid(codes.length), Live)
    val denseLengths = WideText.length(dense, Live)
    expectLengths(dense, denseLengths, Live)
    (0 until Live).foreach { row =>
      denseLengths.isValid(row) shouldBe true
    }
  }

  it should "reuse a same-sized bitmap and refuse a count past it" in {
    val texts = DictUtf8Column.of(
      Array("é", "e\u0301", ""),
      Array(0, 1, 2, 0),
      Validity.pack(4, row => row != 1),
      4,
    )
    val lengths = WideText.length(texts, 4)
    lengths.validity should be theSameInstanceAs texts.validity
    expectLengths(texts, lengths, 4)
    val one = DictUtf8Column.of(Array("a"), Array(0), Validity.allValid(1), 1)
    val thrown = the[IllegalArgumentException] thrownBy WideText.length(one, 2)
    thrown.getMessage should include("outside validity capacity")
  }

  "host" should "extract each used code once and keep the packed nulls" in {
    val texts = wideTexts
    val hosts = WideText.host(texts, Live)
    hosts.length shouldBe Live
    hosts.dictionary.count(_ == "example.com") shouldBe 1
    expectHosts(texts, hosts, Live)
    val dense = DictUtf8Column.of(dictionary, codes, Validity.allValid(codes.length), Live)
    val denseHosts = WideText.host(dense, Live)
    expectHosts(dense, denseHosts, Live)
    denseHosts.dictionary.count(_ == "example.com") shouldBe 1
    val empty = DictUtf8Column.of(Array("a", "b"), Array(0, 1), Validity.allValid(2), 0)
    WideText.length(empty, 0).length shouldBe 0
    WideText.host(empty, 0).length shouldBe 0
  }

  private val Live = 5

  private val dictionary = Array(
    "https://www.example.com/a",
    "http://example.com/b",
    "bare",
    "",
    "https://unused.example/z",
    "https://example.com/a\nb",
  )

  // Dictionary is wider than the live prefix. Bit 6 is set past that prefix and must not
  // become a row. Row 2 is null. Code 0 is repeated.
  private val codes = Array(0, 1, 2, 0, 5, 4, 3, 1)

  private def wideTexts: DictUtf8Column =
    DictUtf8Column.of(dictionary, codes, Validity.pack(codes.length, row => row != 2), Live)

  private def expectLengths(texts: DictUtf8Column, lengths: Int32Column, count: Int): Unit =
    (0 until count).foreach { row =>
      if texts.isValid(row) then
        lengths.isValid(row) shouldBe true
        lengths.values(row) shouldBe TextRule.length(texts.dictionary(texts.codes(row)))
      else lengths.isValid(row) shouldBe false
    }

  private def expectHosts(texts: DictUtf8Column, hosts: DictUtf8Column, count: Int): Unit =
    (0 until count).foreach { row =>
      if texts.isValid(row) then
        hosts.isValid(row) shouldBe true
        hosts.dictionary(hosts.codes(row)) shouldBe HostText.extract(
          texts.dictionary(texts.codes(row)),
        )
      else hosts.isValid(row) shouldBe false
    }
