package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{TextRule, WideColumns, WideInput}

/** Assignment 1599 part 2: ASCII byte mapping on dictionary entries, Unicode fallback. */
@SuppressWarnings(Array("org.wartremover.warts.All"))
final class TestWideTextAscii1599 extends AnyFlatSpec with Matchers:

  private def column(strings: Seq[Option[String]]): (DictUtf8Column, Int) =
    val present = strings.map(_.isDefined).toArray
    val values = strings.map(_.getOrElse("")).toArray
    val batch = WideBatch.encode(
      WideColumns(Vector(WideInput.nullableStrings("s", values, present))),
    )
    (batch.columns.head.asInstanceOf[DictUtf8Column], batch.length)

  private def values(column: DictUtf8Column): Seq[Option[String]] =
    (0 until column.length).map { row =>
      if column.isValid(row) then Some(column.texts(column.codes(row))) else None
    }

  private def check(input: Seq[Option[String]]): Unit =
    val (source, count) = column(input)
    val upper = WideText.upper(source, count)
    val lower = WideText.lower(source, count)
    val present = input.map(_.isDefined)
    values(upper) shouldBe input.map(_.map(TextRule.upper))
    values(lower) shouldBe input.map(_.map(TextRule.lower))
    (0 until count).foreach { row =>
      upper.isValid(row) shouldBe present(row)
      lower.isValid(row) shouldBe present(row)
    }

  "wire upper and lower" should "map ASCII dictionary bytes and collapse case duplicates" in {
    check(Seq(Some("abc"), Some("ABC"), Some(""), None, Some("xYz"), Some("123"), Some("abc")))
    check(Seq(Some("hello WORLD"), Some("-"), Some("~"), None))
  }

  it should "leave non-ASCII text on the Unicode path" in {
    check(Seq(Some("é"), Some("ß"), Some("İ"), Some("a\uD83D\uDE00b"), Some("ABC"), None))
    check(Seq(None, None, Some("plain")))
  }

  it should "match the fallback when the dictionary is larger than the batch" in {
    val input = Seq(Some("Alpha"), Some("BETA"), Some("gamma"), None, Some("delta"), Some("EPS"))
    val (source, _) = column(input)
    val small = 3
    val upper = WideText.upper(source, small)
    val lower = WideText.lower(source, small)
    values(upper) shouldBe input.take(small).map(_.map(TextRule.upper))
    values(lower) shouldBe input.take(small).map(_.map(TextRule.lower))
  }
