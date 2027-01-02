package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.TextRule

/** split_part evaluates once per dictionary entry for a constant separator and index. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
class TestWideTextSplitPart1649 extends AnyFlatSpec with Matchers:

  private def text(
      dictionary: Array[String],
      codes: Array[Int],
      valid: Int => Boolean,
  ): DictUtf8Column =
    DictUtf8Column.of(dictionary, codes, Validity.pack(codes.length, valid), codes.length)

  private def ints(values: Array[Int], valid: Int => Boolean): Int32Column =
    Int32Column.of(values, Validity.pack(values.length, valid), values.length)

  private def longs(values: Array[Long], valid: Int => Boolean): Int64Column =
    Int64Column.of(values, Validity.pack(values.length, valid), values.length)

  private def expect(out: DictUtf8Column, expected: Array[Option[String]]): Unit =
    out.length shouldBe expected.length
    var row = 0
    while row < expected.length do
      expected(row) match
        case Some(want) =>
          out.isValid(row) shouldBe true
          out.dictionary(out.codes(row)) shouldBe want
        case None => out.isValid(row) shouldBe false
      row += 1

  "splitPart" should "reuse one result for repeated source dictionary codes" in {
    val source = text(Array("a-b-c", "x-y"), Array(0, 1, 0, 0, 1), _ => true)
    val sep = text(Array("-"), Array(0, 0, 0, 0, 0), _ != 4)
    val index = ints(Array(2, 2, 2, 2, 2), row => row != 2)
    expect(
      WideText.splitPart(source, sep, index, 5),
      Array(Some("b"), Some("y"), None, Some("b"), None),
    )
  }

  it should "use the per-row path for a varying index and a dictionary larger than the batch" in {
    val source = text(Array("a-b", "c-d", "e-f", "g-h"), Array(0, 1, 2, 3), _ => true)
    val sep = text(Array("-"), Array(0, 0, 0, 0), _ => true)
    val varying = ints(Array(1, 2, 1, 2), _ => true)
    expect(
      WideText.splitPart(source, sep, varying, 4),
      Array(Some("a"), Some("d"), Some("e"), Some("h")),
    )
    val wide = text(Array("a-b-c", "d-e-f"), Array(0, 1), _ => true)
    val constant = ints(Array(2, 2), _ => true)
    expect(WideText.splitPart(wide, sep, constant, 2), Array(Some("b"), Some("e")))
  }

  it should "evaluate a long index once per source code, including negative and missing" in {
    val source = text(Array("a/b/c", "d/e"), Array(0, 0, 1, 1, 0), _ => true)
    val sep = text(Array("/"), Array(0, 0, 0, 0, 0), _ => true)
    val index = longs(Array(-1L, -1L, -1L, -1L, -1L), row => row != 4)
    val expected = Array(
      Some(TextRule.splitPart("a/b/c", "/", -1L)),
      Some(TextRule.splitPart("a/b/c", "/", -1L)),
      Some(TextRule.splitPart("d/e", "/", -1L)),
      Some(TextRule.splitPart("d/e", "/", -1L)),
      None,
    )
    expect(WideText.splitPart(source, sep, index, 5), expected)
    val missing = longs(Array(9L, 9L, 9L, 9L, 9L), _ => true)
    expect(
      WideText.splitPart(source, sep, missing, 5),
      Array(Some(""), Some(""), Some(""), Some(""), Some("")),
    )
  }
