package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.CompareOp

class TestWideTextLargeDictCompare extends AnyFlatSpec with Matchers:

  // 100 x 100 dictionary product (10,000) exceeds the pair-table cap, so `compare` takes the
  // rank/code path. The two dictionaries overlap partially and include the TextRule-distinct
  // pair "é" / "e\u0301".
  private val leftDict: Array[String] =
    Array.tabulate(98)(i => s"l${"%03d".format(i)}") ++ Array("é", "e\u0301")
  private val rightDict: Array[String] =
    Array.tabulate(98)(i => s"l${"%03d".format(i)}") ++ Array("r999", "r998")

  private def column(dictionary: Array[String], codes: Array[Int], nullRows: Set[Int]) =
    DictUtf8Column.of(
      dictionary,
      codes,
      Validity.pack(codes.length, row => !nullRows.contains(row)),
      codes.length,
    )

  private def expected(
      left: DictUtf8Column,
      right: DictUtf8Column,
      op: CompareOp,
  ): Vector[Option[Boolean]] =
    (0 until left.length).map { row =>
      if !left.isValid(row) || !right.isValid(row) then None
      else
        Some(
          CompareOp.text(op, left.dictionary(left.codes(row)), right.dictionary(right.codes(row))),
        )
    }.toVector

  "compare with large dictionaries" should "match per-row text semantics for every op" in {
    val rows = 300
    val leftCodes = Array.tabulate(rows)(row => (row * 7 + 3) % leftDict.length)
    val rightCodes = Array.tabulate(rows)(row => (row * 11 + 5) % rightDict.length)
    val left = column(leftDict, leftCodes, Set(5, 120))
    val right = column(rightDict, rightCodes, Set(7, 200))
    Vector(
      CompareOp.Gt,
      CompareOp.Ge,
      CompareOp.Lt,
      CompareOp.Le,
      CompareOp.Eq,
      CompareOp.Ne,
      CompareOp.Like,
      CompareOp.Unlike,
    )
      .foreach { op =>
        withClue(s"$op") {
          val got = WideText.compare(left, right, op, rows)
          got.length shouldBe rows
          val want = expected(left, right, op)
          (0 until rows).foreach { row =>
            want.lift(row).flatten match
              case None =>
                got.isValid(row) shouldBe false
              case Some(value) =>
                got.isValid(row) shouldBe true
                got.values(row) shouldBe (if value then 1.toByte else 0.toByte)
          }
        }
      }
  }

  it should "keep all-present rows valid when both dictionaries are large" in {
    val rows = 200
    val left = column(leftDict, Array.tabulate(rows)(row => row % leftDict.length), Set.empty)
    val right =
      column(rightDict, Array.tabulate(rows)(row => (row + 1) % rightDict.length), Set.empty)
    val got = WideText.compare(left, right, CompareOp.Lt, rows)
    (0 until rows).foreach { row => got.isValid(row) shouldBe true }
    got.values(0) shouldBe 1.toByte
    got.values(1) shouldBe 1.toByte
    got.values(98) shouldBe (if CompareOp.text(CompareOp.Lt, "é", "r998") then 1.toByte
                             else 0.toByte)
  }
