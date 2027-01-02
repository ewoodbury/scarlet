package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{TextRule, TextTrim, Texts}

/**
 * The string builders in `WideText` write `Array[String]` plus presence and intern through
 * `DictUtf8Column.Words`, so no `Option[String]` is built per row. These tests pin the results
 * (nulls, empty strings, non-ASCII, dictionary-coded input) of the converted functions.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
class TestWideTextPrimitive extends AnyFlatSpec with Matchers:

  private def text(
      dictionary: Array[String],
      codes: Array[Int],
      valid: Int => Boolean,
  ): DictUtf8Column =
    DictUtf8Column.of(dictionary, codes, Validity.pack(codes.length, valid), codes.length)

  private def ints(values: Array[Int], valid: Int => Boolean): Int32Column =
    Int32Column.of(values, Validity.pack(values.length, valid), values.length)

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

  // Dictionary "héllo", "ABC", "", "e\u0301" over rows [0, 1, 2, 3, 0], row 2 null.
  private val base = text(Array("héllo", "ABC", "", "e\u0301"), Array(0, 1, 2, 3, 0), _ != 2)
  private val count = 5

  "slice" should "slice by UTF-16 units and keep nulls" in {
    expect(
      WideText.slice(base, 2, 2, count),
      Array(Some("él"), Some("BC"), None, Some("\u0301"), Some("él")),
    )
  }

  it should "keep an empty string empty" in {
    val empties = text(Array(""), Array(0, 0), _ => true)
    expect(WideText.slice(empties, 1, 2, 2), Array(Some(""), Some("")))
  }

  it should "give the same for bytes as for strings, and make no string" in {
    val words = Vector("30-741-9187", "", "7", "customer 12", "30-000")
    val codes = Array(0, 1, 2, 3, 4, 0, 3)
    val bytes = words.mkString.getBytes(java.nio.charset.StandardCharsets.US_ASCII)
    val starts = words.scanLeft(0)(_ + _.length).toArray
    val present = Array.tabulate(codes.length)(_ != 5)
    val stored = DictUtf8Column.of(
      Texts.trusted(bytes, starts, words.size, ascii = true),
      codes,
      Validity.packed(present),
      codes.length,
    )
    for
      start <- Vector(1, 2, 6, 40)
      units <- Vector(0, 1, 2, 100, Int.MaxValue)
    do
      val sliced = WideText.slice(stored, start, units, codes.length)
      sliced.texts.encoded shouldBe true
      expect(
        sliced,
        codes.zip(present).map { (code, held) =>
          if held then words.lift(code).map(TextRule.slice(_, start, units)) else None
        },
      )
  }

  "upper/lower/reverse/trim" should "map present rows and keep nulls" in {
    expect(
      WideText.upper(base, count),
      Array(Some("HÉLLO"), Some("ABC"), None, Some("E\u0301"), Some("HÉLLO")),
    )
    expect(
      WideText.lower(base, count),
      Array(Some("héllo"), Some("abc"), None, Some("e\u0301"), Some("héllo")),
    )
    expect(
      WideText.reverse(base, count),
      Array(Some("olléh"), Some("CBA"), None, Some("e\u0301"), Some("olléh")),
    )
    expect(
      WideText.trim(base, TextTrim.Both, count),
      Array(Some("héllo"), Some("ABC"), None, Some("e\u0301"), Some("héllo")),
    )
  }

  "trim with chars" should "trim by the second column and keep either null" in {
    val chars = text(Array("h", "x"), Array(0, 1, 0, 0, 1), _ => true)
    expect(
      WideText.trim(base, chars, TextTrim.Both, count),
      Array(Some("éllo"), Some("ABC"), None, Some("e\u0301"), Some("héllo")),
    )
    val nullChars = text(Array("h"), Array(0, 0, 0, 0, 0), row => row != 4)
    expect(
      WideText.trim(base, nullChars, TextTrim.Both, count),
      Array(Some("éllo"), Some("ABC"), None, Some("e\u0301"), None),
    )
  }

  "left/right/repeat" should "cut by count and keep either null" in {
    val widths = ints(Array(2, 3, 1, 2, 0), _ => true)
    expect(
      WideText.left(base, widths, count),
      Array(Some("hé"), Some("ABC"), None, Some("e\u0301"), Some("")),
    )
    expect(
      WideText.right(base, widths, count),
      Array(Some("lo"), Some("ABC"), None, Some("e\u0301"), Some("")),
    )
    expect(
      WideText.repeat(base, ints(Array(2, 0, 1, 1, 1), _ => true), count),
      Array(Some("héllohéllo"), Some(""), None, Some("e\u0301"), Some("héllo")),
    )
  }

  "concat" should "join present rows and skip nulls only when asked" in {
    val other = text(Array("!", "é"), Array(0, 1, 0, 0, 1), _ => true)
    expect(
      WideText.concat(base, other, skipNull = false, count),
      Array(Some("héllo!"), Some("ABCé"), None, Some("e\u0301!"), Some("hélloé")),
    )
    val nullRight = text(Array("!"), Array(0, 0, 0, 0, 0), row => row != 1)
    expect(
      WideText.concat(base, nullRight, skipNull = false, count),
      Array(Some("héllo!"), None, None, Some("e\u0301!"), Some("héllo!")),
    )
    expect(
      WideText.concat(base, nullRight, skipNull = true, count),
      Array(Some("héllo!"), Some("ABC"), Some("!"), Some("e\u0301!"), Some("héllo!")),
    )
    expect(
      WideText.concat(nullRight, base, skipNull = true, count),
      Array(Some("!héllo"), Some("ABC"), Some("!"), Some("!e\u0301"), Some("!héllo")),
    )
  }

  "concatWs" should "join present parts and keep a null separator null" in {
    val sep = text(Array(","), Array(0, 0, 0, 0, 0), _ => true)
    val parts = Vector(
      text(Array("a"), Array(0, 0, 0, 0, 0), row => row != 2),
      text(Array("é"), Array(0, 0, 0, 0, 0), _ => true),
    )
    expect(
      WideText.concatWs(sep, parts, count),
      Array(Some("a,é"), Some("a,é"), Some("é"), Some("a,é"), Some("a,é")),
    )
    val nullSep = text(Array(","), Array(0, 0, 0, 0, 0), row => row != 0)
    expect(
      WideText.concatWs(nullSep, parts, count),
      Array(None, Some("a,é"), Some("é"), Some("a,é"), Some("a,é")),
    )
  }

  "replace/translate" should "use all three columns and keep any null" in {
    val search = text(Array("l", "x"), Array(0, 1, 0, 0, 0), _ => true)
    val put = text(Array("L", "y"), Array(0, 1, 0, 0, 0), _ => true)
    expect(
      WideText.replace(base, search, put, count),
      Array(Some("héLLo"), Some("ABC"), None, Some("e\u0301"), Some("héLLo")),
    )
    expect(
      WideText.translate(base, search, put, count),
      Array(Some("héLLo"), Some("ABC"), None, Some("e\u0301"), Some("héLLo")),
    )
    val nullPut = text(Array("L"), Array(0, 0, 0, 0, 0), row => row != 4)
    expect(
      WideText.replace(base, search, nullPut, count),
      Array(Some("héLLo"), Some("ABC"), None, Some("e\u0301"), None),
    )
  }

  "replace with a single-entry search and put" should "replace each entry once and keep any null" in {
    // Literal `from`/`to` (one dictionary entry each) make one result per entry, reused
    // by every row with that entry, so a row that is null in any of the three columns
    // stays null.
    val search = text(Array("l"), Array(0, 0, 0, 0, 0), _ => true)
    val put = text(Array("L"), Array(0, 0, 0, 0, 0), _ => true)
    expect(
      WideText.replace(base, search, put, count),
      Array(Some("héLLo"), Some("ABC"), None, Some("e\u0301"), Some("héLLo")),
    )
    val nullSearch = text(Array("l"), Array(0, 0, 0, 0, 0), row => row != 1)
    expect(
      WideText.replace(base, nullSearch, put, count),
      Array(Some("héLLo"), None, None, Some("e\u0301"), Some("héLLo")),
    )
    val nullPut = text(Array("L"), Array(0, 0, 0, 0, 0), row => row != 3)
    expect(
      WideText.replace(base, search, nullPut, count),
      Array(Some("héLLo"), Some("ABC"), None, None, Some("héLLo")),
    )
  }

  "chr" should "map code points and keep nulls" in {
    expect(
      WideText.chr(ints(Array(233, 65, 0, 101, 233), _ => true), count),
      Array(Some("é"), Some("A"), Some("\u0000"), Some("e"), Some("é")),
    )
    expect(
      WideText.chr(ints(Array(233, 65, 0, 101, 233), row => row != 2), count),
      Array(Some("é"), Some("A"), None, Some("e"), Some("é")),
    )
  }

  "splitPart" should "split on the delimiter and keep any null" in {
    val source = text(Array("a,b,é", "x"), Array(0, 0, 1, 0, 0), _ => true)
    val delim = text(Array(","), Array(0, 0, 0, 0, 0), _ => true)
    expect(
      WideText.splitPart(source, delim, ints(Array(1, 2, 3, 0, -1), _ => true), count),
      Array(Some("a"), Some("b"), Some(""), Some(""), Some("é")),
    )
    expect(
      WideText.splitPart(source, delim, ints(Array(1, 2, 3, 0, -1), row => row != 3), count),
      Array(Some("a"), Some("b"), Some(""), None, Some("é")),
    )
  }

  "lpad/rpad" should "pad with the fill column and keep any null" in {
    val widths = ints(Array(7, 3, 5, 4, 5), _ => true)
    val fill = text(Array("é", "."), Array(0, 1, 0, 0, 0), _ => true)
    expect(
      WideText.lpad(base, widths, fill, count),
      Array(Some("ééhéllo"), Some("ABC"), None, Some("éé" + "e\u0301"), Some("héllo")),
    )
    expect(
      WideText.rpad(base, widths, fill, count),
      Array(Some("hélloéé"), Some("ABC"), None, Some("e\u0301éé"), Some("héllo")),
    )
    val nullFill = text(Array("é"), Array(0, 0, 0, 0, 0), row => row != 1)
    expect(
      WideText.lpad(base, widths, nullFill, count),
      Array(Some("ééhéllo"), None, None, Some("éé" + "e\u0301"), Some("héllo")),
    )
  }
