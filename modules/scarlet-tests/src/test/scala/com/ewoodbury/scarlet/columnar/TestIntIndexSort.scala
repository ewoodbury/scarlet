package com.ewoodbury.scarlet.columnar.internal

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The index sort takes another way by the number of rows. Each gives the one stable order. */
class TestIntIndexSort extends AnyFlatSpec with Matchers:

  private val sizes = Vector(
    0,
    1,
    2,
    25,
    IntIndexSort.InsertRows,
    IntIndexSort.InsertRows + 1,
    1025,
    8193,
    IntIndexSort.WideRows - 1,
    IntIndexSort.WideRows,
    131073,
  )

  private def check(rows: Int, keyOf: Int => Int, present: Int => Boolean): Unit =
    val keys = Array.tabulate(rows)(keyOf)
    val words = new Array[Long]((rows + 63) / 64)
    (0 until rows).filter(present).foreach(row => words(row >> 6) |= 1L << (row & 63))
    // The rows come in an order of their own, which equal keys keep.
    val start = Array.tabulate(rows)(row => rows - 1 - row)
    val order = start.clone()
    IntIndexSort.sort(keys, words, order)
    val wanted = start.sortBy(row => if present(row) then keys(row) else 0)
    withClue(s"$rows rows: ") { java.util.Arrays.equals(order, wanted) shouldBe true }

  "IntIndexSort" should "sort any number of rows and keep equal keys in place" in {
    sizes.foreach { rows =>
      check(rows, row => row * 0x9e3779b9, _ => true)
      check(rows, row => row % 7 - 3, _ => true)
      check(rows, row => if row % 2 == 0 then Int.MinValue else Int.MaxValue, _ => true)
    }
  }

  it should "order an absent key as zero" in {
    sizes.foreach(rows => check(rows, row => row * 0x9e3779b9, _ % 3 != 0))
  }
