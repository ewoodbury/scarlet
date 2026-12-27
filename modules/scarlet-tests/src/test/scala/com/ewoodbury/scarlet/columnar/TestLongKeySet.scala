package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

class TestLongKeySet extends AnyFlatSpec with Matchers:

  private def longs(values: Seq[Option[Long]]): Int64Column =
    val buffer = new Array[Long](values.size)
    val present = new Array[Boolean](values.size)
    values.zipWithIndex.foreach { (cell, row) =>
      cell.foreach { value =>
        buffer(row) = value
        present(row) = true
      }
    }
    Int64Column.of(buffer, Validity.packed(present), values.size)

  private def ints(values: Seq[Option[Int]]): Int32Column =
    val buffer = new Array[Int](values.size)
    val present = new Array[Boolean](values.size)
    values.zipWithIndex.foreach { (cell, row) =>
      cell.foreach { value =>
        buffer(row) = value
        present(row) = true
      }
    }
    Int32Column.of(buffer, Validity.packed(present), values.size)

  "LongKeySet" should "probe each matching outer row once despite duplicate inner keys" in {
    val set = LongKeySet.build(longs(Seq(Some(10L), Some(20L), Some(10L), Some(20L))))
    set.size shouldBe 2
    val (hits, count) = set.probe(longs(Seq(Some(10L), Some(99L), Some(20L), Some(10L))))
    count shouldBe 3
    hits.take(count).toSeq shouldBe Seq(0, 2, 3)
  }

  it should "never insert a null inner key and never match a null outer key" in {
    val set = LongKeySet.build(longs(Seq(None, Some(7L))))
    set.size shouldBe 1
    val (hits, count) = set.probe(longs(Seq(None, Some(7L), Some(8L))))
    count shouldBe 1
    hits.take(count).toSeq shouldBe Seq(1)
  }

  it should "match nothing from an empty inner side" in {
    val set = LongKeySet.build(longs(Seq.empty))
    set.size shouldBe 0
    val (hits, count) = set.probe(longs(Seq(Some(1L), None)))
    count shouldBe 0
    hits.take(count).toSeq shouldBe Seq.empty[Int]
  }

  it should "keep unmatched and null outer keys for anti probing" in {
    val set = LongKeySet.build(longs(Seq(Some(5L))))
    val (hits, count) = set.probeAnti(longs(Seq(Some(5L), Some(6L), None)))
    count shouldBe 2
    hits.take(count).toSeq shouldBe Seq(1, 2)
  }

  it should "widen int keys on both sides" in {
    val set = LongKeySet.build(ints(Seq(Some(3), Some(3))))
    val (hits, count) = set.probe(ints(Seq(Some(4), Some(3), None)))
    count shouldBe 1
    hits.take(count).toSeq shouldBe Seq(1)
  }
