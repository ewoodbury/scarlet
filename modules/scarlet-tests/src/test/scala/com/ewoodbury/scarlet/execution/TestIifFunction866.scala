package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.core.*

/**
 * Assignment 866: `IIF(cond, a, b)` is `CASE WHEN cond THEN a ELSE b END`. The bundled DuckDB has
 * no `IIF` function, so these pin the CASE semantics with explicit expected cells through
 * [[SqlQueryCheck.samePaths]] (optimize on and off, and the row path).
 */
final class TestIifFunction866 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def pinned(sql: String, expected: List[Vector[Cell]]): Unit =
    samePaths(sql, nums)._1 shouldBe expected

  "iif" should "take the then arm when the condition is true and the else arm when false" in {
    pinned(
      "select iif(k = 1, 'one', 'other') from nums where k = 1",
      List(Vector(Cell.Utf8("one"))),
    )
    pinned(
      "select iif(k = 99, 'one', 'other') from nums where k = 1",
      List(Vector(Cell.Utf8("other"))),
    )
  }

  it should "take the else arm on a null condition" in {
    pinned(
      "select iif(null, 'one', 'other') from nums where k = 1",
      List(Vector(Cell.Utf8("other"))),
    )
    pinned(
      "select iif(k = null, 'one', 'other') from nums where k = 1",
      List(Vector(Cell.Utf8("other"))),
    )
  }

  it should "return null when the chosen arm is null" in {
    pinned(
      "select iif(k = 1, null, 'other') from nums where k = 1",
      List(Vector(Cell.Null)),
    )
    pinned(
      "select iif(k = 99, 'one', null) from nums where k = 1",
      List(Vector(Cell.Null)),
    )
  }

  it should "widen mixed numeric arms through the CASE binding" in {
    pinned(
      "select iif(k = 1, 1, 2.5) from nums where k = 1",
      List(Vector(Cell.Decimal(11, 1, 10))),
    )
    pinned(
      "select iif(k = 99, 1, 2.5) from nums where k = 1",
      List(Vector(Cell.Decimal(11, 1, 25))),
    )
  }

  it should "evaluate column arms" in {
    pinned(
      "select iif(k = 1, k, 99) from nums where k = 1",
      List(Vector(Cell.Int32(1))),
    )
    pinned(
      "select iif(k = 99, k, 99) from nums where k = 1",
      List(Vector(Cell.Int32(99))),
    )
  }
