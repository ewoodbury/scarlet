package com.ewoodbury.scarlet.columnar

import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{DictHashes, Utf8Codes}

/** Batches cut from one decoded dictionary keep that dictionary, unless an entry repeats. */
class TestDictUtf8Share extends AnyFlatSpec with Matchers:

  private def texts(column: DictUtf8Column): Vector[Option[String]] =
    Vector.tabulate(column.length)(row =>
      Option.when(column.validity.isValid(row))(column.dictionary(column.codes(row))),
    )

  private def shared(view: Utf8Codes, present: Array[Boolean]): DictUtf8Column =
    DictCode
      .share(view, present, present.length, present.forall(identity))
      .getOrElse(fail("the dictionary has no repeats"))

  "a shared dictionary" should "be the decoder's own array, with absent rows at code zero" in {
    val view = new Utf8Codes(Array(2, 1, 2), Array("a", "b", "c"))
    val whole = shared(view, Array(true, true, true))
    (whole.dictionary eq view.dictionary) shouldBe true
    (whole.codes eq view.codes) shouldBe true
    val holes = shared(view, Array(true, false, true))
    (holes.dictionary eq view.dictionary) shouldBe true
    holes.codes.toVector shouldBe Vector(2, 0, 2)
    view.codes.toVector shouldBe Vector(2, 1, 2)
    texts(holes) shouldBe Vector(Some("c"), None, Some("c"))
  }

  it should "be refused when an entry repeats" in {
    val view = new Utf8Codes(Array(0, 1), Array("a", new String("a")))
    DictCode.share(view, Array(true, true), 2, fullyPresent = true) shouldBe
      Option.empty[DictUtf8Column]
  }

  it should "join back into one column without a new dictionary" in {
    val dictionary = Array("a", "b", "c", "d")
    val hashes = new DictHashes(dictionary)
    val batches = Vector(Array(0, 1), Array(3, 3)).map { codes =>
      val column = shared(new Utf8Codes(codes, dictionary, hashes), Array(true, true))
      new ColumnBatch(Vector(LogicalType.Utf8Dict), Vector(column), 2)
    }
    ColumnBatches.concat(batches).columns.headOption match
      case Some(column: DictUtf8Column) =>
        (column.dictionary eq dictionary) shouldBe true
        texts(column) shouldBe Vector("a", "b", "d", "d").map(Some(_))
      case other => fail(s"concat gave $other")
  }

  "a dictionary's index" should "find every entry and nothing else" in {
    val random = new Random(7L)
    (1 to 200).foreach { _ =>
      val dictionary =
        Array.fill(random.nextInt(300))(random.nextInt(5000).toString).distinct
      val hashes = new DictHashes(dictionary)
      hashes.distinct shouldBe true
      dictionary.zipWithIndex.foreach { (text, code) => hashes.codeOf(text) shouldBe code }
      hashes.codeOf("absent") shouldBe -1
    }
  }

  it should "tell strings of one hash apart, and see a repeat" in {
    "Aa".hashCode shouldBe "BB".hashCode
    val hashes = new DictHashes(Array("Aa", "BB"))
    hashes.distinct shouldBe true
    hashes.codeOf("BB") shouldBe 1
    val repeated = new DictHashes(Array("BB", "Aa", "BB"))
    repeated.distinct shouldBe false
    repeated.codeOf("BB") shouldBe 0
  }

  "a fitted column" should "hold the same rows over no more entries than rows" in {
    val dictionary = Array.tabulate(100)(_.toString)
    val column = DictUtf8Column.of(
      dictionary,
      Array(90, 5, 90, 0),
      Validity.packed(Array(true, true, true, false)),
      4,
    )
    val fitted = column.fitted(column.length)
    texts(fitted) shouldBe texts(column)
    fitted.dictionary.toVector shouldBe Vector("90", "5")
    (column.fitted(100) eq column) shouldBe true
  }

  "intern ids" should "stay the same across batches of one dictionary" in {
    val dictionary = Array.tabulate(50)(_.toString)
    def of(codes: Int*) =
      DictUtf8Column.of(dictionary, codes.toArray, Validity.allValid(codes.length), codes.length)
    val intern = new DictIntern
    val first = intern.idsOf(of(4, 9))(4)
    val again = intern.idsOf(of(9, 30, 4))
    again(4) shouldBe first
    Set(again(4), again(9), again(30)) should have size 3
    again(9) shouldBe intern.idOf("9")
  }
