package com.ewoodbury.scarlet.columnar

import java.nio.charset.StandardCharsets

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.Texts

/** A searched case over text keeps the bytes of its arms and gives the same strings. */
class TestCaseText extends AnyFlatSpec with Matchers:

  private val rowCount = 6

  private val chosen: Column =
    BoolColumn.of(
      Array[Byte](1, 0, 1, 0, 1, 0),
      Validity.packed(Array(true, true, true, true, false, true)),
      rowCount,
    )

  private def encoded(texts: String*): Texts =
    val bytes = texts.map(_.getBytes(StandardCharsets.UTF_8))
    Texts.checked(bytes.toArray.flatten, bytes.scanLeft(0)(_ + _.length).toArray, 0, texts.size)

  private def column(texts: Texts, codes: Int*): DictUtf8Column =
    DictUtf8Column.of(texts, codes.toArray, Validity.allValid(rowCount), rowCount)

  private def run(left: DictUtf8Column, right: Option[DictUtf8Column]): DictUtf8Column =
    val columns = Vector[Column](chosen, left) ++ right
    val batch = new ColumnBatch(columns.map(_.logicalType), columns, rowCount)
    WideCase.column(batch, 0, Some(1), right.map(_ => 2), ColumnKind.Utf8, rowCount) match
      case text: DictUtf8Column => text
      case other => fail(s"found ${other.logicalType}")

  private def cells(column: DictUtf8Column): Vector[Option[String]] =
    Vector.tabulate(rowCount)(row =>
      Option.when(column.isValid(row))(column.texts(column.codes(row))),
    )

  "a case over text" should "take each row from its arm without making strings" in {
    val left = column(encoded("a", "é", "both"), 0, 1, 1, 0, 0, 0)
    val right = column(encoded("both", "", "z"), 0, 0, 0, 1, 2, 2)
    val out = run(left, Some(right))
    cells(out) shouldBe Vector(Some("a"), Some("both"), Some("é"), Some(""), None, Some("z"))
    out.texts.encoded shouldBe true
  }

  it should "give one code to a text that both arms hold" in {
    val left = column(encoded("same"), 0, 0, 0, 0, 0, 0)
    val right = column(encoded("other", "same"), 1, 1, 1, 1, 1, 1)
    val out = run(left, Some(right))
    out.texts.length shouldBe 1
    cells(out) shouldBe Vector(
      Some("same"),
      Some("same"),
      Some("same"),
      Some("same"),
      None,
      Some("same"),
    )
  }

  it should "write null where an arm is missing" in {
    val out = run(column(encoded("a", "b"), 0, 0, 1, 0, 0, 0), None)
    cells(out) shouldBe Vector(Some("a"), None, Some("b"), None, None, None)
  }

  it should "keep a string that has no UTF-8 form" in {
    val broken = "x" + 0xd800.toChar.toString
    Texts.one(broken).encoded shouldBe false
    Texts.one("é").encoded shouldBe true
    val left = column(encoded("a"), 0, 0, 0, 0, 0, 0)
    val right = column(Texts.one(broken), 0, 0, 0, 0, 0, 0)
    cells(run(left, Some(right))) shouldBe
      Vector(Some("a"), Some(broken), Some("a"), Some(broken), None, Some(broken))
  }
