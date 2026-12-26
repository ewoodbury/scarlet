package com.ewoodbury.scarlet.columnar

import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.{DictCode, DictUtf8Column}
import com.ewoodbury.scarlet.core.internal.Utf8Codes

/**
 * Recoding a decoder's dictionary view builds the same column as interning every row's text,
 * whatever order, repeats, unused entries, and nulls the source dictionary has.
 */
class TestDictUtf8Recode extends AnyFlatSpec with Matchers:

  private final case class Shape(
      dictionary: Array[String],
      codes: Array[Int],
      present: Array[Boolean],
  ):
    val values: Array[String] =
      Array.tabulate(codes.length)(row => if present(row) then dictionary(codes(row)) else "")

  private def described(column: DictUtf8Column) =
    (
      column.dictionary.toVector,
      column.codes.toVector,
      column.length,
      Vector.tabulate(column.length)(column.validity.isValid),
    )

  private def check(shape: Shape): DictUtf8Column =
    val length = shape.codes.length
    val full = shape.present.forall(identity)
    val before = shape.codes.toVector
    val recoded = DictCode.recode(
      new Utf8Codes(shape.codes, shape.dictionary),
      shape.present,
      length,
      full,
    )
    val interned = DictCode.encode(shape.values, shape.present, length, full)
    described(recoded) shouldBe described(interned)
    shape.codes.toVector shouldBe before
    recoded

  "dictionary recode" should "share codes already in first-seen order" in {
    val shape = Shape(Array("a", "b"), Array(0, 1, 0), Array(true, true, true))
    (check(shape).codes eq shape.codes) shouldBe true
  }

  it should "merge repeated entries, drop unused ones, and reorder to first appearance" in {
    val shape = Shape(
      Array("b", "unused", "a", new String("b"), ""),
      Array(2, 3, 0, 4, 2),
      Array(true, true, true, true, true),
    )
    check(shape).dictionary.toVector shouldBe Vector("a", "b", "")
  }

  it should "give absent rows code zero whatever the source code was" in {
    val shape = Shape(Array("a", "b"), Array(1, 0, 1, 1), Array(false, true, false, true))
    check(shape).codes.toVector shouldBe Vector(0, 0, 0, 1)
  }

  it should "handle no rows and no present rows" in {
    check(Shape(Array.empty[String], Array.emptyIntArray, Array.empty[Boolean])).length shouldBe 0
    val absent = Shape(Array.empty[String], Array(0, 0), Array(false, false))
    check(absent).dictionary shouldBe empty
  }

  it should "match the text path on random dictionaries across validity words" in {
    val random = new Random(538L)
    (1 to 400).foreach { _ =>
      val size = 1 + random.nextInt(200)
      val length = random.nextInt(300)
      val dictionary = Array.fill(size)(s"v${random.nextInt(size)}")
      val nulls = random.nextInt(3)
      val present = Array.fill(length)(nulls == 0 || random.nextInt(nulls + 1) != 0)
      val codes = Array.fill(length)(random.nextInt(size))
      val _ = check(Shape(dictionary, codes, present))
    }
  }
