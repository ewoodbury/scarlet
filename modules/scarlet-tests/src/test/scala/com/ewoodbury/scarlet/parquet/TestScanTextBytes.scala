package com.ewoodbury.scarlet.parquet

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.{WideArrays, WideInput}
import com.ewoodbury.scarlet.parquet.internal.Utf8Buffer

/** The strings that a scan makes count as memory, and those of a caller's own table do not. */
class TestScanTextBytes extends AnyFlatSpec with Matchers:

  private val rows = 1000
  private val words = Array.tabulate(rows)(row => s"$row" + "y" * 200)
  private val textBytes = words.iterator.map(_.length.toLong).sum

  private def size(input: WideInput): Long = WideArrays.bytes(Vector(input))

  private def filled(): Utf8Buffer =
    val buffer = new Utf8Buffer("v")
    words.foreach(buffer.add)
    buffer

  "a text column with no dictionary" should "count the strings that the scan made" in {
    size(filled().input) should (be > textBytes and be < textBytes * 3 / 2)
  }

  it should "count about the part of them that a filter leaves" in {
    val tenth = size(filled().select(Array.tabulate(rows / 10)(_ * 10), rows / 10))
    tenth should (be > textBytes / 11 and be < textBytes / 6)
  }

  "a text column of the caller's own table" should "not count its strings" in {
    size(WideInput.ownedStrings("v", words)) should be < 10000L
  }
