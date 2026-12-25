package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

class TestPrimitiveHashJoin extends AnyFlatSpec with Matchers:

  private def validityWithNulls(length: Int, nullRows: Set[Int]): Validity =
    val words = Validity.allocate(length)
    (0 until length).filterNot(nullRows.contains).foreach(Validity.setBit(words, _))
    Validity.fromWords(words, length)

  "PrimitiveHashJoin" should "probe long keys with duplicates, nulls, and hit marking" in {
    val build = Int64Column.of(
      Array(1L, 1L, 2L, 0L, 0L),
      validityWithNulls(5, Set(3)),
      5,
    )
    val probe = Int64Column.of(Array(1L, 0L, 0L, 3L), validityWithNulls(4, Set(1)), 4)
    val hit = new Array[Boolean](4)
    val (buildAt, probeAt, rows) =
      PrimitiveHashJoin.build(build).writeIndices(probe, Some(hit))
    rows shouldBe 3
    buildAt.toSeq shouldBe Seq(1, 0, 4)
    probeAt.toSeq shouldBe Seq(0, 0, 2)
    hit.toSeq shouldBe Seq(true, false, true, false)
  }

  it should "probe int keys through the widened table" in {
    val build = Int32Column.of(Array(-1, 7, 7), Validity.allValid(3), 3)
    val probe = Int32Column.of(Array(7, -1, 9), Validity.allValid(3), 3)
    val hit = new Array[Boolean](3)
    val (buildAt, probeAt, rows) =
      PrimitiveHashJoin.buildInt(build).writeIndicesInt(probe, Some(hit))
    rows shouldBe 3
    buildAt.toSeq shouldBe Seq(2, 1, 0)
    probeAt.toSeq shouldBe Seq(0, 0, 1)
    hit.toSeq shouldBe Seq(true, true, false)
  }

  it should "return no matches for empty sides" in {
    val empty = Int64Column.of(Array.emptyLongArray, Validity.allValid(0), 0)
    val probe = Int64Column.of(Array(1L), Validity.allValid(1), 1)
    val fromEmpty = PrimitiveHashJoin.build(empty).writeIndices(probe)
    fromEmpty._1.toSeq shouldBe Seq.empty[Int]
    fromEmpty._2.toSeq shouldBe Seq.empty[Int]
    fromEmpty._3 shouldBe 0
    val toEmpty = PrimitiveHashJoin.build(probe).writeIndices(empty)
    toEmpty._1.toSeq shouldBe Seq.empty[Int]
    toEmpty._2.toSeq shouldBe Seq.empty[Int]
    toEmpty._3 shouldBe 0
  }
