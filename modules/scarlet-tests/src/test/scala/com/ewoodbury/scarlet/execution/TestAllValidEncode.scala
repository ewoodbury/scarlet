package com.ewoodbury.scarlet.execution

import scala.collection.immutable.ArraySeq

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{BoolArrays, Partition, StringArrays}
import com.ewoodbury.scarlet.execution.SuiteFixtures.*

/** Owned string and boolean encode against the iterable encoders. */
class TestAllValidEncode extends AnyFlatSpec with Matchers:

  "all-valid strings" should "match the iterable encoder on one owned array" in {
    val values = Array("b", "a", "b", "", "a", "c")
    sameStrings(values)
    val batch = BatchCodec.allValidStrings(values)
    val column = utf8(batch)
    column.dictionary.toSeq shouldBe Seq("b", "a", "", "c")
    column.codes.toSeq shouldBe Seq(0, 1, 0, 2, 1, 3)
    values(0) = "later"
    column.dictionary.toSeq shouldBe Seq("b", "a", "", "c")
    BatchCodec.decodeStrings(batch) shouldBe Seq("b", "a", "b", "", "a", "c")
  }

  it should "match on an empty array" in {
    sameStrings(Array.empty[String])
  }

  it should "match on one element" in {
    val values = Array("only")
    sameStrings(values)
    val column = utf8(BatchCodec.allValidStrings(values))
    column.dictionary.toSeq shouldBe Seq("only")
    column.codes.toSeq shouldBe Seq(0)
  }

  it should "share one code for duplicate strings" in {
    val values = Array("red", "red", "red")
    sameStrings(values)
    val column = utf8(BatchCodec.allValidStrings(values))
    column.dictionary.toSeq shouldBe Seq("red")
    column.codes.toSeq shouldBe Seq(0, 0, 0)
  }

  it should "keep an empty string present" in {
    val values = Array("", "")
    sameStrings(values)
    val column = utf8(BatchCodec.allValidStrings(values))
    column.dictionary.toSeq shouldBe Seq("")
    column.codes.toSeq shouldBe Seq(0, 0)
    column.isValid(0) shouldBe true
    column.isValid(1) shouldBe true
    BatchCodec.decodeStrings(BatchCodec.allValidStrings(values)) shouldBe Seq("", "")
  }

  it should "keep a null absent on the iterable path" in {
    val absent = BatchCodec.stringElement(None)
    val iterable = DictUtf8Column.fromIterable(Seq("a", absent, ""))
    val nullable = DictUtf8Column.fromNullable(Seq(Some("a"), None, Some("")))
    val boxed = utf8(onlyBatch(SourceEncode.encodeStrings(Seq(Partition(Seq("a", absent, ""))))))
    sameAbsent(iterable)
    sameAbsent(nullable)
    sameAbsent(boxed)
    val decoded = onlyBatch(SourceEncode.encodeStrings(Seq(Partition(Seq("a", absent, "")))))
    BatchCodec.decodeStrings(decoded) shouldBe Seq("a", absent, "")
  }

  "the dictionary table" should "match a first-seen reference over repeats" in {
    val values = Array("b", "a", "b", "", "a", "c", "b", "a", "", "d", "c")
    sameReference(values)
  }

  it should "give equal-hash strings different codes" in {
    "Aa".hashCode() shouldBe "BB".hashCode()
    val values = Array("Aa", "BB", "Aa", "BB", "Aa")
    sameReference(values)
    val column = DictUtf8Column.allValid(values)
    column.dictionary.toSeq shouldBe Seq("Aa", "BB")
    column.codes.toSeq shouldBe Seq(0, 1, 0, 1, 0)
  }

  it should "cross many table growths with 100000 distinct keys" in {
    val values = Array.tabulate(100000)(index => s"key-$index")
    sameReference(values)
    val column = DictUtf8Column.allValid(values)
    column.dictionary.toVector shouldBe values.toVector
    column.codes.toVector shouldBe Vector.tabulate(100000)(identity)
  }

  it should "reuse one code per key for 1000 keys repeated 100 times" in {
    val values = Array.tabulate(100000)(index => s"key-${index % 1000}")
    sameReference(values)
    val column = DictUtf8Column.allValid(values)
    column.dictionary.length shouldBe 1000
  }

  it should "keep eight distinct values over 1e6 rows in a small dictionary" in {
    val values = Array.tabulate(1000000)(index => s"v${index % 8}")
    val column = DictUtf8Column.allValid(values)
    column.dictionary.toVector shouldBe Vector.tabulate(8)(index => s"v$index")
    column.codes.length shouldBe 1000000
    column.codes(0) shouldBe 0
    column.codes(1) shouldBe 1
    column.codes(7) shouldBe 7
    column.codes(8) shouldBe 0
    column.codes.forall(code => code >= 0 && code < 8) shouldBe true
    column.length shouldBe 1000000
  }

  it should "match the reference with absent slots on both nullable paths" in {
    val cells = Seq(Some("a"), None, Some("b"), None, Some(""), Some("a"), None)
    val (words, codes) = referenceNullable(cells)
    words shouldBe Vector("a", "b", "")
    codes shouldBe Vector(0, 0, 1, 0, 2, 0, 0)
    val iterable = DictUtf8Column.fromIterable(cells.map(BatchCodec.stringElement))
    val nullable = DictUtf8Column.fromNullable(cells)
    Seq(iterable, nullable).foreach { column =>
      column.dictionary.toVector shouldBe words
      column.codes.toVector shouldBe codes
      column.isValid(1) shouldBe false
      column.isValid(3) shouldBe false
      column.isValid(6) shouldBe false
      column.isValid(0) shouldBe true
      column.isValid(4) shouldBe true
    }
  }

  "all-valid bools" should "write the same bytes for a true and false mix" in {
    sameBools(Array(true, false, true, false, false))
    sameBools(Array.tabulate(70)(index => (index % 3) != 0))
  }

  it should "write the same bytes for one true, one false, and an empty array" in {
    sameBools(Array(true))
    sameBools(Array(false))
    sameBools(Array.empty[Boolean])
  }

  private def sameStrings(values: Array[String]): Unit =
    val owned = DictUtf8Column.allValid(values)
    val iterable = DictUtf8Column.fromIterable(ArraySeq.unsafeWrapArray(values))
    owned.codes.toSeq shouldBe iterable.codes.toSeq
    owned.dictionary.toSeq shouldBe iterable.dictionary.toSeq
    owned.validity.words.toSeq shouldBe iterable.validity.words.toSeq
    owned.validity.words.toSeq shouldBe Validity.allValid(values.length).words.toSeq
    val batch = BatchCodec.allValidStrings(values)
    utf8(batch).codes.toSeq shouldBe owned.codes.toSeq
    utf8(batch).dictionary.toSeq shouldBe owned.dictionary.toSeq
    BatchCodec.decodeStrings(batch) shouldBe values.toSeq

    val fromOwned = utf8(
      onlyBatch(SourceEncode.encodeStrings(Seq(Partition(StringArrays(values))))),
    )
    val fromBoxed = utf8(onlyBatch(SourceEncode.encodeStrings(Seq(Partition(values.toVector)))))
    fromOwned.codes.toSeq shouldBe owned.codes.toSeq
    fromOwned.dictionary.toSeq shouldBe owned.dictionary.toSeq
    fromOwned.validity.words.toSeq shouldBe owned.validity.words.toSeq
    fromBoxed.codes.toSeq shouldBe owned.codes.toSeq
    fromBoxed.dictionary.toSeq shouldBe owned.dictionary.toSeq
    fromBoxed.validity.words.toSeq shouldBe owned.validity.words.toSeq
    val decoded = onlyBatch(SourceEncode.encodeStrings(Seq(Partition(StringArrays(values)))))
    BatchCodec.decodeStrings(decoded) shouldBe values.toSeq

  private def sameAbsent(column: DictUtf8Column): Unit =
    column.isValid(0) shouldBe true
    column.isValid(1) shouldBe false
    column.isValid(2) shouldBe true
    column.dictionary.toSeq shouldBe Seq("a", "")
    column.codes.toSeq shouldBe Seq(0, 0, 1)

  /**
   * The encoder and the iterable path both agree with a plain first-seen map: the dictionary in
   * first-seen order and one code per value. Immutable fold, so the reference cannot inherit any
   * order or code the table invents.
   */
  private def sameReference(values: Array[String]): Unit =
    val (words, codes) = reference(values.toIndexedSeq)
    val owned = DictUtf8Column.allValid(values)
    owned.dictionary.toVector shouldBe words
    owned.codes.toVector shouldBe codes
    val iterable = DictUtf8Column.fromIterable(ArraySeq.unsafeWrapArray(values))
    iterable.dictionary.toVector shouldBe words
    iterable.codes.toVector shouldBe codes

  private def reference(values: Iterable[String]): (Vector[String], Vector[Int]) =
    val (dict, _, codes) = values.foldLeft(
      (Vector.empty[String], Map.empty[String, Int], Vector.empty[Int]),
    ) { case ((dict, index, codes), text) =>
      index.get(text) match
        case Some(code) => (dict, index, codes :+ code)
        case None =>
          val code = dict.length
          (dict :+ text, index.updated(text, code), codes :+ code)
    }
    (dict, codes)

  /** The same reference with absent rows: an absent slot is invalid and its code stays zero. */
  private def referenceNullable(values: Seq[Option[String]]): (Vector[String], Vector[Int]) =
    val (dict, _, codes) = values.foldLeft(
      (Vector.empty[String], Map.empty[String, Int], Vector.empty[Int]),
    ) { case ((dict, index, codes), cell) =>
      cell match
        case None => (dict, index, codes :+ 0)
        case Some(text) =>
          index.get(text) match
            case Some(code) => (dict, index, codes :+ code)
            case None =>
              val code = dict.length
              (dict :+ text, index.updated(text, code), codes :+ code)
    }
    (dict, codes)

  private def sameBools(values: Array[Boolean]): Unit =
    val expected = values.map(bit => if (bit) 1.toByte else 0.toByte).toSeq
    val owned = boolColumn(BatchCodec.copiedBools(values))
    val boxed = boolColumn(BatchCodec.bools(values.toVector))
    val wrapped = boolColumn(BatchCodec.bools(new ArraySeq.ofBoolean(values)))
    owned.values.toSeq shouldBe expected
    boxed.values.toSeq shouldBe expected
    wrapped.values.toSeq shouldBe expected
    owned.validity.words.toSeq shouldBe Validity.allValid(values.length).words.toSeq
    boxed.validity.words.toSeq shouldBe owned.validity.words.toSeq
    wrapped.validity.words.toSeq shouldBe owned.validity.words.toSeq
    BatchCodec.decodeBools(BatchCodec.copiedBools(values)) shouldBe values.toSeq
    val encoded = onlyBatch(SourceEncode.encodeBools(Seq(Partition(BoolArrays(values)))))
    BatchCodec.decodeBools(encoded) shouldBe values.toSeq
    boolColumn(encoded).values.toSeq shouldBe expected
    boolColumn(encoded).validity.words.toSeq shouldBe owned.validity.words.toSeq

  private def utf8(batch: ColumnBatch): DictUtf8Column =
    batch.columns match
      case Seq(column: DictUtf8Column) => column
      case other => fail(s"expected a DictUtf8 column, got $other")

  private def boolColumn(batch: ColumnBatch): BoolColumn =
    batch.columns match
      case Seq(column: BoolColumn) => column
      case other => fail(s"expected a Bool column, got $other")
