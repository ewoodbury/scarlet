package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.support.Check

class TestGroupedBatch809 extends AnyFlatSpec with Matchers:

  private val intBatch: GroupedIntBatch =
    GroupedIntBatch(
      Int32Column.of(Array(10, 20, 30), Validity.allValid(3), 3),
      Array(0, 2, 3, 3),
      Array(1, 2, 3),
      Validity.pack(3, row => row != 1),
    )

  private val stringBatch: GroupedStringBatch =
    GroupedStringBatch(
      DictUtf8Column.of(Array("a", "b"), Array(0, 1), Validity.allValid(2), 2),
      Array(0, 1, 1),
      Array(7),
      Validity.pack(1, _ => true),
    )

  private val longBatch: GroupedLongBatch =
    GroupedLongBatch(
      Int64Column.of(Array(100L, 200L), Validity.allValid(2), 2),
      Array(0, 2, 2),
      Array(11L, 12L),
      Validity.pack(2, row => row != 0),
    )

  private val intLongBatch: GroupedIntLongBatch =
    GroupedIntLongBatch(
      Int32Column.of(Array(5, 6), Validity.allValid(2), 2),
      Array(0, 2, 2),
      Int64Column.of(Array(50L, 60L), Validity.pack(2, row => row != 1), 2),
    )

  /** A clear value bit is the text `null`. The iterator is read as references. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def texts[A](rows: Seq[(A, Iterable[Any])]): Seq[(A, Seq[String])] =
    rows.map { (key, values) =>
      val refs = values.iterator.asInstanceOf[Iterator[AnyRef]]
      (key, refs.map(cell => if (Check.isNull(cell)) "null" else Check.text(cell)).toSeq)
    }

  "GroupedIntBatch" should "share length, groups, valuesFor, and rows with the other batches" in {
    intBatch.length shouldBe 3
    intBatch.groups shouldBe 3
    intBatch.valuesFor(0) shouldBe Vector(1, 2)
    intBatch.valuesFor(1) shouldBe Vector(3)
    intBatch.valuesFor(2) shouldBe Vector.empty[Int]
    texts(intBatch.rows) shouldBe Seq(
      (10, Seq("1", "null")),
      (20, Seq("3")),
      (30, Seq.empty[String]),
    )
    an[IllegalArgumentException] should be thrownBy intBatch.valuesFor(-1)
    an[IllegalArgumentException] should be thrownBy intBatch.valuesFor(3)
  }

  it should "have an empty bucket with no groups" in {
    GroupedIntBatch.empty.length shouldBe 0
    GroupedIntBatch.empty.groups shouldBe 0
    GroupedIntBatch.empty.rows shouldBe Seq.empty[(Int, Iterable[Int])]
    an[IllegalArgumentException] should be thrownBy GroupedIntBatch.empty.valuesFor(0)
  }

  "GroupedStringBatch" should "match int batches, keying rows by dictionary text" in {
    stringBatch.length shouldBe 2
    stringBatch.groups shouldBe 2
    stringBatch.valuesFor(0) shouldBe Vector(7)
    stringBatch.valuesFor(1) shouldBe Vector.empty[Int]
    texts(stringBatch.rows) shouldBe Seq(
      ("a", Seq("7")),
      ("b", Seq.empty[String]),
    )
    an[IllegalArgumentException] should be thrownBy stringBatch.valuesFor(2)
    GroupedStringBatch.empty.groups shouldBe 0
    GroupedStringBatch.empty.rows shouldBe Seq.empty[(String, Iterable[Int])]
  }

  "GroupedLongBatch" should "match int batches, keeping null values in rows" in {
    longBatch.length shouldBe 2
    longBatch.groups shouldBe 2
    longBatch.valuesFor(0) shouldBe Vector(11L, 12L)
    longBatch.valuesFor(1) shouldBe Vector.empty[Long]
    texts(longBatch.rows) shouldBe Seq(
      (100L, Seq("null", "12")),
      (200L, Seq.empty[String]),
    )
    an[IllegalArgumentException] should be thrownBy longBatch.valuesFor(-1)
    GroupedLongBatch.empty.groups shouldBe 0
    GroupedLongBatch.empty.rows shouldBe Seq.empty[(Long, Iterable[Long])]
  }

  "GroupedIntLongBatch" should "keep null long values in rows and reject out-of-range groups" in {
    intLongBatch.length shouldBe 2
    intLongBatch.groups shouldBe 2
    texts(intLongBatch.rows) shouldBe Seq(
      (5, Seq("50", "null")),
      (6, Seq.empty[String]),
    )
    an[IllegalArgumentException] should be thrownBy intLongBatch.valuesFor(2)
    GroupedIntLongBatch.empty.groups shouldBe 0
    GroupedIntLongBatch.empty.rows shouldBe Seq.empty[(Int, Iterable[Long])]
  }

end TestGroupedBatch809
