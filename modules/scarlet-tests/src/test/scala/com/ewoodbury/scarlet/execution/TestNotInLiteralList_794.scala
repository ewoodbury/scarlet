package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Differential tests against DuckDB for `NOT IN` with several literals (assignment 794). A row
 * stays only when the column is present and equals none of the literals; a null list member keeps
 * no row, and a null column value is dropped. Every query runs through
 * [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and DuckDB on the same tables.
 * The float NaN cases use [[SqlQueryCheck.samePaths]] with pinned keys instead, because
 * `duckPaths` compares rows through `BigDecimal`, which cannot hold NaN.
 */
final class TestNotInLiteralList_794 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val w: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ofCells(
            ColumnField("k", ColumnKind.Int32),
            Vector(
              Cell.Int32(1),
              Cell.Int32(2),
              Cell.Int32(3),
              Cell.Int32(4),
              Cell.Int32(5),
              Cell.Int32(6),
              Cell.Int32(7),
            ),
          ),
          WideInput.ofCells(
            ColumnField("i", ColumnKind.Int32),
            Vector(
              Cell.Int32(1),
              Cell.Int32(2),
              Cell.Int32(3),
              Cell.Int32(4),
              Cell.Null,
              Cell.Int32(6),
              Cell.Int32(7),
            ),
          ),
          WideInput.ofCells(
            ColumnField("s", ColumnKind.Utf8),
            Vector(
              Cell.Utf8("Apple"),
              Cell.Utf8("banana"),
              Cell.Utf8("Cherry"),
              Cell.Utf8("date"),
              Cell.Utf8("Elderberry"),
              Cell.Null,
              Cell.Utf8("fig"),
            ),
          ),
          WideInput.ofCells(
            ColumnField("d", ColumnKind.Float64),
            Vector(
              Cell.Float64(1.0),
              Cell.Float64(2.0),
              Cell.Float64(Double.NaN),
              Cell.Float64(4.0),
              Cell.Float64(5.0),
              Cell.Float64(6.0),
              Cell.Float64(7.0),
            ),
          ),
        ),
        2,
      ),
    )

  "NOT IN with several int literals" should "agree with DuckDB" in {
    duckPaths("select k, i from w where i not in (1, 3) order by k", w)
    duckPaths("select k, i from w where i not in (-2, 1) order by k", w)
    duckPaths("select k, i from w where i not in (1) order by k", w)
  }

  "NOT IN with several string literals" should "agree with DuckDB" in {
    duckPaths("select k, s from w where s not in ('Apple', 'banana') order by k", w)
  }

  "NOT IN with a null list member" should "keep no row" in {
    duckPaths("select k from w where i not in (1, null) order by k", w)
    duckPaths("select k from w where s not in ('Apple', null) order by k", w)
    duckPaths("select k from w where i not in (null) order by k", w)
  }

  "NOT IN dropping a null column value" should "agree with DuckDB" in {
    // k = 5 has a null i and k = 6 a null s; both stay out of every result above.
    duckPaths("select k, i from w where i not in (1, 3) order by k", w)
    duckPaths("select k, s from w where s not in ('Apple', 'banana') order by k", w)
  }

  "NOT IN combined with AND" should "agree with DuckDB" in {
    duckPaths("select k, i from w where i not in (1, 3) and k > 2 order by k", w)
  }

  "NOT IN matching every present value" should "return no rows" in {
    duckPaths("select k from w where i not in (1, 2, 3, 4, 6, 7) order by k", w)
    duckPaths("select k from w where i not in (1, 2, 3, 4, 5, 6, 7) order by k", w)
  }

  "NOT IN with several float literals" should "keep a NaN row" in {
    val (rows, _) = samePaths("select k from w where d not in (1.0, 2.0) order by k", w)
    rows shouldBe List(
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(4)),
      Vector(Cell.Int32(5)),
      Vector(Cell.Int32(6)),
      Vector(Cell.Int32(7)),
    )
  }

  "NOT IN with one float literal" should "keep a NaN row" in {
    val (rows, _) = samePaths("select k from w where d not in (1.0) order by k", w)
    rows shouldBe List(
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(4)),
      Vector(Cell.Int32(5)),
      Vector(Cell.Int32(6)),
      Vector(Cell.Int32(7)),
    )
  }
