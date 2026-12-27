package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.{DictUtf8Column, WideBatch}
import com.ewoodbury.scarlet.core.internal.{Utf8Codes, WideColumns, WideInput, WideUtf8}

/**
 * A filter or limit gathers rows through `WideUtf8.copyRows`. The dictionary view has to survive
 * that gather, including nulls and an empty selection, so a later encode does not hash the text
 * again.
 */
class TestUtf8CodesGather681 extends AnyFlatSpec with Matchers:

  private val dictionary = Array("alpha", "beta", "gamma")

  /** Rows: alpha, null, beta, alpha, gamma. The null's code is unused. */
  private def codedTable(): WideColumns =
    val values = Array("alpha", "", "beta", "alpha", "gamma")
    val present = Array(true, false, true, true, true)
    val codes = Array(0, 7, 1, 0, 2)
    WideColumns(
      Vector(
        WideInput.ownedCodedStrings(
          "city",
          values,
          present,
          Some(new Utf8Codes(codes, dictionary)),
        ),
      ),
    )

  private def utf8(table: WideColumns): WideUtf8 =
    table.columns.collect { case column: WideUtf8 => column }.lift(0) match
      case Some(column) => column
      case None => fail("expected a string column")

  private def viewOf(column: WideUtf8): Utf8Codes =
    column.coded match
      case Some(view) => view
      case None => fail("dictionary view was dropped")

  "a gathered dictionary string column" should "keep codes for the surviving rows" in {
    val kept = codedTable().slice(1, 4)
    val column = utf8(kept)
    column.length shouldBe 3
    column.fullyPresent shouldBe false
    val view = viewOf(column)
    view.dictionary should be theSameInstanceAs dictionary
    view.codes.toVector shouldBe Vector(7, 1, 0)
    column.present.toVector shouldBe Vector(false, true, true)
    column.values.toVector shouldBe Vector("", "beta", "alpha")
    (0 until column.length).foreach { row =>
      if column.present(row) then column.values(row) shouldBe view.dictionary(view.codes(row))
    }
  }

  it should "keep the view when the gather is empty" in {
    val column = utf8(codedTable().slice(2, 2))
    column.length shouldBe 0
    column.fullyPresent shouldBe true
    val view = viewOf(column)
    view.codes.length shouldBe 0
    view.dictionary should be theSameInstanceAs dictionary
  }

  it should "keep the view when every gathered row is null" in {
    val column = utf8(codedTable().slice(1, 2))
    column.length shouldBe 1
    column.fullyPresent shouldBe false
    column.present(0) shouldBe false
    val view = viewOf(column)
    view.codes.toVector shouldBe Vector(7)
    view.dictionary should be theSameInstanceAs dictionary
  }

  it should "copy a repeated row index without changing the dictionary" in {
    val rows = Array(4, 0, 4)
    val column = utf8(codedTable()).copyRows(rows, rows.length) match
      case copied: WideUtf8 => copied
      case _ => fail("copyRows changed the column kind")
    val view = viewOf(column)
    view.dictionary should be theSameInstanceAs dictionary
    view.codes.toVector shouldBe Vector(2, 0, 2)
    column.values.toVector shouldBe Vector("gamma", "alpha", "gamma")
    column.fullyPresent shouldBe true
    (0 until column.length).foreach { row =>
      column.values(row) shouldBe view.dictionary(view.codes(row))
    }
  }

  it should "encode the gathered codes as the same column as the text" in {
    val gathered = codedTable().slice(0, 5)
    val column = utf8(gathered)
    val fromText = WideInput.ownedNullableStrings("city", column.values, column.present)
    described(gathered) shouldBe described(WideColumns(Vector(fromText)))
  }

  it should "leave an uncoded string column uncoded" in {
    val plain = WideColumns(
      Vector(
        WideInput.ownedNullableStrings(
          "city",
          Array("alpha", "", "beta"),
          Array(true, false, true),
        ),
      ),
    )
    utf8(plain.slice(0, 2)).coded shouldBe Option.empty[Utf8Codes]
  }

  it should "keep the same dictionary through a rename" in {
    val renamed = codedTable().project(Vector((0, "place")))
    val column = utf8(renamed)
    column.field.name shouldBe "place"
    viewOf(column).dictionary should be theSameInstanceAs dictionary
    viewOf(column).codes.toVector shouldBe Vector(0, 7, 1, 0, 2)
  }

  private def described(table: WideColumns): (Vector[String], Vector[Int], Vector[Boolean]) =
    val encoded = WideBatch.encode(table).columns.collect { case found: DictUtf8Column => found }
    val found = encoded.lift(0).getOrElse(fail("expected a dictionary string column"))
    (
      found.dictionary.toVector,
      found.codes.toVector,
      Vector.tabulate(found.length)(found.validity.isValid),
    )
