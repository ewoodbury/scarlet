package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*

/**
 * Assignment 814: `WideOrderSupport.sortRows` bounds its indexed copy and sorted result against
 * `QueryOptions.current.memoryLimitBytes`. The query `MemoryAccount` is not visible on every
 * thread that sorts, so the bound is enforced against the options here and is not shared with the
 * query account. A 1-byte limit refuses a non-empty working set, a generous limit and no limit
 * keep today's order, nulls stay last in both directions, and empty input estimates zero.
 */
class TestWideOrderSupportMemoryLimit814 extends AnyFlatSpec with Matchers:

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  private val fields = Vector(
    ColumnField("k", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
  )

  private def row(k: Cell, v: Cell, name: Cell): Row =
    Row(fields, Vector(k, v, name))

  private def rows: Vector[Row] = Vector(
    row(Cell.Int32(2), Cell.Int32(20), Cell.Utf8("b")),
    row(Cell.Int32(1), Cell.Int32(30), Cell.Utf8("a")),
    row(Cell.Null, Cell.Int32(10), Cell.Utf8("n")),
    row(Cell.Int32(1), Cell.Int32(10), Cell.Utf8("c")),
    row(Cell.Int32(3), Cell.Null, Cell.Null),
  )

  private def sort(
      input: Vector[Row],
      keys: Vector[(Int, Boolean)],
  ): Vector[Row] =
    WideOrderSupport.sortRows(input, keys, fields)

  private def names(sorted: Vector[Row]): Vector[Cell] =
    sorted.map(_.cells.lift(2).getOrElse(Cell.Null))

  "one-key sorts" should "keep order, stability, and nulls last" in {
    names(sort(rows, Vector((0, false)))) shouldBe Vector(
      Cell.Utf8("a"),
      Cell.Utf8("c"),
      Cell.Utf8("b"),
      Cell.Null,
      Cell.Utf8("n"),
    )
    names(sort(rows, Vector((0, true)))) shouldBe Vector(
      Cell.Null,
      Cell.Utf8("b"),
      Cell.Utf8("a"),
      Cell.Utf8("c"),
      Cell.Utf8("n"),
    )
    names(sort(rows, Vector((2, false)))) shouldBe Vector(
      Cell.Utf8("a"),
      Cell.Utf8("b"),
      Cell.Utf8("c"),
      Cell.Utf8("n"),
      Cell.Null,
    )
  }

  "two-key and multi-key sorts" should "apply later keys on ties" in {
    names(sort(rows, Vector((0, false), (1, false)))) shouldBe Vector(
      Cell.Utf8("c"),
      Cell.Utf8("a"),
      Cell.Utf8("b"),
      Cell.Null,
      Cell.Utf8("n"),
    )
    names(sort(rows, Vector((1, false), (0, false), (2, false)))) shouldBe Vector(
      Cell.Utf8("c"),
      Cell.Utf8("n"),
      Cell.Utf8("b"),
      Cell.Utf8("a"),
      Cell.Null,
    )
  }

  "a generous limit" should "keep today's order" in {
    QueryOptions.using(generous)(sort(rows, Vector((0, false)))) shouldBe
      sort(rows, Vector((0, false)))
  }

  "a 1-byte limit" should "refuse a non-empty sort" in {
    an[MemoryLimitExceededException] should be thrownBy
      QueryOptions.using(tiny)(sort(rows, Vector((0, false))))
    an[MemoryLimitExceededException] should be thrownBy
      QueryOptions.using(tiny)(sort(rows, Vector((0, false), (1, false))))
  }

  "an empty input" should "succeed under a 1-byte limit" in {
    QueryOptions.using(tiny)(sort(Vector.empty[Row], Vector((0, false)))) shouldBe
      Vector.empty[Row]
  }
