package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * `count(*)` and `sum` over two-column Int32 inputs with filters on one or both columns, compared
 * against the DuckDB oracle. These run through `Selection.count` and `Selection.sumInt32` on the
 * columnar pair path; the helpers live in `SelectionCount` after the 1012 split, with no behavior
 * change.
 */
final class TestSelectionCountSum1012 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  /** Ungrouped aggregate queries return a scalar `Value` for a lone count or sum. */
  private def agreeScalar(sql: String): Unit =
    val fromDuck = DuckConformance.query(sql, tables, Set.empty)
    fromDuck should have length 1
    val fromScarlet = Sql.run(sql, tables) match
      case QueryResult.Value(Some(value), _) => List(Vector(Cell.Int64(value)))
      case QueryResult.Value(None, _) => fail("expected a scalar value")
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
    sameRows(fromScarlet, fromDuck) shouldBe true

  private def input(name: String, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, ColumnKind.Int32), cells)

  private val kv: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input(
        "k",
        Vector(
          Cell.Int32(1),
          Cell.Int32(2),
          Cell.Int32(3),
          Cell.Null,
          Cell.Int32(2),
          Cell.Int32(5),
          Cell.Int32(4),
        ),
      ),
      input(
        "v",
        Vector(
          Cell.Int32(10),
          Cell.Int32(20),
          Cell.Null,
          Cell.Int32(40),
          Cell.Int32(25),
          Cell.Int32(15),
          Cell.Int32(35),
        ),
      ),
    ),
    2,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array.empty[Int]),
      WideInput.nullableInts("v", Array.empty[Int], Array.empty[Boolean]),
    ),
    1,
  )

  private val tables: Map[String, Dataset[Row]] = Map("kv" -> kv, "empty" -> empty)

  "count(*) with filters on both columns" should "agree with DuckDB" in {
    agreeScalar("select count(*) from kv where k > 1 and v >= 20")
  }

  "sum(v) with filters on both columns" should "agree with DuckDB" in {
    agreeScalar("select sum(v) from kv where k > 1 and v >= 20")
  }

  "sum(k) with a filter on the other column" should "agree with DuckDB" in {
    agreeScalar("select sum(k) from kv where v > 15")
  }

  "count(*) with mixed bounds on both columns" should "agree with DuckDB" in {
    agreeScalar("select count(*) from kv where k >= 2 and v < 30")
  }

  "count(*) on an empty input" should "agree with DuckDB" in {
    agreeScalar("select count(*) from empty")
  }
