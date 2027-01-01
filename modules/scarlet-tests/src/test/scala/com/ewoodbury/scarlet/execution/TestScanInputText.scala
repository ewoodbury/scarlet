package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * A scan's text column keeps its memory count, and its form, when it is lined up with a schema.
 */
class TestScanInputText extends AnyFlatSpec with Matchers:

  private val field = ColumnField("v", ColumnKind.Utf8)
  private val flags = Array(true, false, true)

  private def owned(input: WideInput): WideUtf8 =
    ScanInputs.owned(field, BatchAccess.create(Vector(input.toColumn)), 0).map(_.toColumn) match
      case Some(found: WideUtf8) => found
      case other => fail(s"not text: $other")

  "strings that a scan made" should "still count" in {
    val made = WideInput.ownedCodedStrings("v", Array("a", "", "b"), flags, None, false, 5000L)
    owned(made).textBytes shouldBe 5000L
    WideArrays.bytes(Vector(made)) should be > 5000L
  }

  "text that is only codes" should "stay so, and give its strings when asked" in {
    val view = new Utf8Codes(Array(1, 0, 0), Array("b", "a"))
    val found = owned(WideInput.codedText("v", view, Array.empty[String], flags, false))
    found.held.length shouldBe 0
    found.cell(0) shouldBe Cell.Utf8("a")
    found.cell(1) shouldBe Cell.Null
    found.held.length shouldBe 0
    found.values.toVector shouldBe Vector("a", "", "b")
    found.held.length shouldBe 3
  }
