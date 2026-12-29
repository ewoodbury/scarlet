package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.{GroupList, Measure}
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/**
 * Direct coverage of the `GroupList.fold` fallback key path: multi-key, null components, decimal
 * canonicalization, empty keys.
 */
final class TestGroupListFold_741 extends AnyFlatSpec with Matchers:

  private val intField = ColumnField("k", ColumnKind.Int32)
  private val longField = ColumnField("v", ColumnKind.Int64)

  it should "keep first-seen order and count multi-key groups" in {
    val rows = Vector(
      Vector[Cell](Cell.Int32(1), Cell.Int64(10L)),
      Vector[Cell](Cell.Int32(2), Cell.Int64(20L)),
      Vector[Cell](Cell.Int32(1), Cell.Int64(30L)),
    )
    GroupList.fold(
      Vector(intField, longField),
      Vector(0),
      Vector(Measure.Sum(1)),
      rows,
    ) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Int64(2L), Cell.Int64(40L)),
      Vector(Cell.Int32(2), Cell.Int64(1L), Cell.Int64(20L)),
    )
  }

  it should "keep (NULL, 1), (NULL, 2), and (NULL, NULL) distinct" in {
    val rows = Vector(
      Vector[Cell](Cell.Null, Cell.Int64(1L)),
      Vector[Cell](Cell.Null, Cell.Int64(2L)),
      Vector[Cell](Cell.Null, Cell.Null),
      Vector[Cell](Cell.Null, Cell.Int64(1L)),
    )
    GroupList.fold(
      Vector(intField, longField),
      Vector(0, 1),
      Vector.empty,
      rows,
    ) shouldBe Vector(
      Vector(Cell.Null, Cell.Int64(1L), Cell.Int64(2L)),
      Vector(Cell.Null, Cell.Int64(2L), Cell.Int64(1L)),
      Vector(Cell.Null, Cell.Null, Cell.Int64(1L)),
    )
  }

  it should "fold equal decimals at different scales into one group, keeping the first display" in {
    val decimalField = ColumnField("d", ColumnKind.Decimal(10, 2))
    val rows = Vector(
      Vector[Cell](Cell.Decimal(10, 2, 150L), Cell.Int64(1L)),
      Vector[Cell](Cell.Decimal(10, 3, 1500L), Cell.Int64(2L)),
    )
    GroupList.fold(
      Vector(decimalField, longField),
      Vector(0),
      Vector(Measure.Sum(1)),
      rows,
    ) shouldBe Vector(
      Vector(Cell.Decimal(10, 2, 150L), Cell.Int64(2L), Cell.Int64(3L)),
    )
  }

  it should "emit one group for empty keys, even on empty input" in {
    GroupList.fold(Vector(intField), Vector.empty, Vector(Measure.Sum(0)), Vector.empty) shouldBe
      Vector(Vector(Cell.Int64(0L), Cell.Null))
    GroupList.fold(
      Vector(intField),
      Vector.empty,
      Vector(Measure.Sum(0)),
      Vector(Vector[Cell](Cell.Int32(7))),
    ) shouldBe Vector(Vector(Cell.Int64(1L), Cell.Int64(7L)))
  }
