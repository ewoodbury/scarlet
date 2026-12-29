package com.ewoodbury.scarlet.columnar.internal

import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.{DictHashes, TextGather, Texts}

/** The string table gives the same codes from bytes, from strings, and from a mix of the two. */
@SuppressWarnings(Array("org.wartremover.warts.All"))
final class TestWordsBytes extends AnyFlatSpec with Matchers:

  private def bytesOf(values: Seq[String]): Texts =
    val gather = new TextGather(values.size)
    values.foreach(value => gather.add(value))
    gather.take()._1

  private def value(random: Random): String =
    val base = random.nextInt(3000).toString
    if random.nextInt(5) == 0 then s"\u00e9\ud83d\ude00$base" else s"entry $base"

  private def check(stringsFrom: Int): Unit =
    val random = new Random(stringsFrom)
    val words = Words.empty
    var seen = Vector.empty[String]
    var published = Vector.empty[(Texts, Vector[String])]
    (0 until 40).foreach { round =>
      val values = Vector.fill(100)(value(random)).distinct
      val texts = if round < stringsFrom then bytesOf(values) else Texts.of(values.toArray)
      values.indices.foreach { at =>
        val code = words.intern(texts, at, values(at).hashCode)
        if code == seen.size then seen = seen :+ values(at)
        seen(code) shouldBe values(at)
        words.hashOf(code) shouldBe values(at).hashCode
      }
      words.count shouldBe seen.size
      seen.distinct.size shouldBe seen.size
      published = published :+ (words.toTexts, seen)
    }
    words.toTexts.encoded shouldBe (stringsFrom >= 40)
    // Later entries never change a dictionary that was handed out.
    published.foreach { case (texts, then0) => texts.all.toVector shouldBe then0 }

  "the string table" should "hold bytes while every entry is bytes" in check(40)

  it should "turn to strings at the first string" in check(20)

  it should "hold strings when it starts with one" in check(0)

  it should "refer to long text and pack what little is left of it" in {
    val values = Vector.tabulate(30000)(i => s"$i ${"long text " * 9}")
    val texts = bytesOf(values)
    def table(source: Texts, codes: Seq[Int]): Texts =
      val words = Words.empty
      codes.foreach(at => words.intern(source, at, source.hash(at)))
      words.toTexts
    val all = table(texts, values.indices)
    all.picked shouldBe true
    all.leaves.length shouldBe 1
    // A table over a table refers to the first text, not to the table between.
    val evens = table(all, values.indices.by(2))
    evens.picked shouldBe true
    evens.leaves.toVector shouldBe Vector(texts)
    val few = table(evens, 0 until 2100 by 3)
    few.picked shouldBe false
    all.all.toVector shouldBe values
    evens.all.toVector shouldBe values.indices.by(2).map(values)
    few.all.toVector shouldBe (0 until 2100 by 3).map(i => values(i * 2))
  }

  it should "not write to a column it adopted" in {
    val first = Words.empty
    val values = Vector.tabulate(50)(i => s"value $i")
    val texts = bytesOf(values)
    values.indices.foreach(at => first.intern(texts, at, values(at).hashCode))
    val column = first.column(Array.tabulate(50)(identity), Validity.allValid(50), 50)
    val tables = Vector.fill(2)(Words.empty)
    tables.foreach(_.adopt(column) shouldBe true)
    tables.zipWithIndex.foreach { case (table, at) =>
      table.intern(bytesOf(Seq(s"new $at")), 0, s"new $at".hashCode) shouldBe 50
      table.intern("value 7") shouldBe 7
    }
    first.intern("another") shouldBe 50
    tables.zipWithIndex.foreach { case (table, at) =>
      table.toTexts.all.toVector shouldBe values :+ s"new $at"
    }
    column.dictionary.toVector shouldBe values
  }

  it should "share the index of a dictionary that was checked for repeats" in {
    val values = Vector.tabulate(3000)(i => s"value $i")
    val texts = bytesOf(values)
    def column(dictionary: Texts, rows: Int): (DictHashes, DictUtf8Column) =
      val store = new DictHashes(dictionary)
      val codes = Array.tabulate(rows)(_ % dictionary.length)
      (store, DictUtf8Column.hashed(dictionary, store, codes, Validity.allValid(rows), rows))
    val (store, used) = column(texts, 500)
    // Nothing has shown yet that no text repeats.
    Words.empty.adopt(used) shouldBe false
    store.distinct shouldBe true
    val index = store.index.toVector
    index.count(_ != 0) shouldBe 3000
    val tables = Vector.fill(2)(Words.empty)
    tables.foreach(_.adopt(used) shouldBe true)
    val more = Vector.tabulate(9000)(i => s"value ${i * 2}")
    val others = bytesOf(more)
    tables.foreach { table =>
      val ids = more.indices.map(at => table.intern(others, at, more(at).hashCode))
      ids.take(1500) shouldBe (0 until 3000 by 2)
      ids.drop(1500) shouldBe (3000 until 10500)
      table.toTexts.all.toVector shouldBe values ++ more.drop(1500)
    }
    store.index.toVector shouldBe index

    val (repeats, twice) = column(Texts.of(Array("a", "b", new String("a"))), 3)
    repeats.distinct shouldBe false
    Words.empty.adopt(twice) shouldBe false
    // A few rows do not pay for a long dictionary.
    val (long, few) = column(texts, 100)
    long.distinct shouldBe true
    Words.empty.adopt(few) shouldBe false
  }
