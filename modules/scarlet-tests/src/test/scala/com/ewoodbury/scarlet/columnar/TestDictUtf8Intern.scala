package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.{DictIntern, DictUtf8Column}

/** Dictionary interning: first-seen code order, hash collisions, resizes, and null handling. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
class TestDictUtf8Intern extends AnyFlatSpec with Matchers:

  private def fnvReference(text: String): Int =
    var hash = 0x811c9dc5
    var index = 0
    while index < text.length do
      hash ^= text.charAt(index).toInt
      hash *= 0x01000193
      index += 1
    hash

  "DictIntern" should "assign stable ids and preserve FNV-1a hashes" in {
    val intern = new DictIntern
    val first = intern.idOf("héllo")
    intern.idOf("héllo") shouldBe first
    intern.idOf("world") should not be first
    intern.hashOf(first) shouldBe fnvReference("héllo")
    intern.hashOf(intern.idOf("world")) shouldBe fnvReference("world")
    intern.hashOf(intern.idOf("")) shouldBe fnvReference("")
  }

  "DictUtf8Column.fromIterable" should "keep first-seen order across resizes" in {
    val values = (0 until 500).map(i => s"key-$i").toVector ++ Vector("key-7", "key-499", "")
    val column = DictUtf8Column.fromIterable(values)
    column.dictionary.length shouldBe 501
    column.dictionary(0) shouldBe "key-0"
    column.dictionary(500) shouldBe ""
    column.codes(500) shouldBe 7
    column.codes(501) shouldBe 499
    column.codes(502) shouldBe 500
  }

  it should "keep empty string distinct from null" in {
    val column = DictUtf8Column.fromNullable(
      Vector(Some("a"), None, Some(""), Some("a"), None),
    )
    column.dictionary.toVector shouldBe Vector("a", "")
    column.codes.toVector shouldBe Vector(0, 0, 1, 0, 0)
    column.validity.isValid(0) shouldBe true
    column.validity.isValid(1) shouldBe false
    column.validity.isValid(2) shouldBe true
    column.validity.isValid(4) shouldBe false
  }

  it should "intern multi-byte strings by exact value" in {
    val column = DictUtf8Column.fromIterable(
      Vector("é", "e\u0301", "é", "😀", "😀", "€"),
    )
    column.dictionary.toVector shouldBe Vector("é", "e\u0301", "😀", "€")
    column.codes.toVector shouldBe Vector(0, 1, 0, 2, 2, 3)
  }
