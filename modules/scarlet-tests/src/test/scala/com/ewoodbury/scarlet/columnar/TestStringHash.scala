package com.ewoodbury.scarlet.columnar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.runtime.local.HashPartitioner

/** `String.hashCode` contract shared with the row `HashPartitioner`. */
class TestStringHash extends AnyFlatSpec with Matchers:

  private val partitioner = new HashPartitioner
  private val accent = "é"
  private val emoji = "😀"

  "StringHash" should "match HashPartitioner for null, empty, accented, and emoji keys" in {
    agrees(nullKey, 1)
    agrees(nullKey, 8)
    agrees("", 3)
    agrees("", 8)
    agrees(accent, 4)
    agrees(accent, 8)
    agrees(emoji, 5)
    agrees(emoji, 8)
    StringHash.hash(nullKey) shouldBe StringHash.Null
    StringHash.hash("") shouldBe 0
    StringHash.Null shouldBe 0
    StringHash.hash(accent) shouldBe accent.hashCode()
    StringHash.hash(emoji) shouldBe emoji.hashCode()
  }

  it should "hash each dictionary string once and never the code" in {
    val dictionary = Array("", accent, emoji, "red")
    val hashed = StringHash.hashDictionary(dictionary)

    hashed.length shouldBe dictionary.length
    hashed shouldBe dictionary.map(text => StringHash.hash(text))
    hashed.zipWithIndex.exists { (codeHash, code) => codeHash != code } shouldBe true
  }

  it should "hash each dictionary entry in dictionary order by its own String.hashCode" in {
    // Pins the table against the raw contract, not StringHash.hash: the index is the code, the
    // hash is that entry's String.hashCode, colliding entries keep their own codes and hash
    // identically, and "" hashes to 0.
    val dictionary = Array("red", accent, emoji, "Aa", "BB", "")
    val hashed = StringHash.hashDictionary(dictionary)

    hashed.length shouldBe dictionary.length
    hashed shouldBe dictionary.map(text => text.hashCode())
    val byText = dictionary.zip(hashed).toMap
    byText("Aa") shouldBe byText("BB")
    byText("Aa") shouldBe "Aa".hashCode()
    byText("") shouldBe 0
  }

  it should "hash a null dictionary entry to Null, which is 0" in {
    val dictionary = Array(nullKey, "")
    val hashed = StringHash.hashDictionary(dictionary)

    hashed.toSeq shouldBe Seq(StringHash.Null, 0)
    StringHash.Null shouldBe 0
  }

  it should "hash an empty dictionary to an empty hash array" in {
    StringHash.hashDictionary(Array.empty[String]).toSeq shouldBe Seq.empty[Int]
  }

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullKey: String = null

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def agrees(key: String, partitions: Int): Unit =
    val code = StringHash.hash(key)
    Math.floorMod(code, partitions) shouldBe partitioner.partition(key, partitions)
