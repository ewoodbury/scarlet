package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.{SqlBatch, SqlQueryCheck}

/**
 * Regression coverage for the anti-join null outer-key semantics: NOT EXISTS keeps an outer row
 * whose correlated key is null, with or without an extra inequality. NOT IN keeps its three-valued
 * rules: a null inner key yields no rows, a null outer key yields no rows against a non-empty
 * subquery, and an empty subquery keeps every outer row including the null key.
 */
class TestSqlNotExistsNullOuterKey extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val l: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("lid", Array(3, 4, 5)),
      WideInput.nullableInts("k", Array(2, 3, 0), Array(true, true, false)),
      WideInput.ints("v", Array(10, 20, 30)),
    ),
    2,
  )

  private val r: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("k", Array(1, 1, 4, 0), Array(true, true, true, false)),
      WideInput.ints("v", Array(10, 20, 30, 40)),
    ),
    2,
  )

  private val rClean: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array(1, 1, 4)),
      WideInput.ints("v", Array(10, 20, 30)),
    ),
    2,
  )

  private val rEmpty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array.empty[Int]),
      WideInput.ints("v", Array.empty[Int]),
    ),
    2,
  )

  private def tables(rTable: Dataset[Row]): Map[String, Dataset[Row]] =
    Map("l" -> l, "r" -> rTable)

  private val allLids: List[Vector[Cell]] =
    List(Vector(Cell.Int32(3)), Vector(Cell.Int32(4)), Vector(Cell.Int32(5)))

  private val nonNullLids: List[Vector[Cell]] =
    List(Vector(Cell.Int32(3)), Vector(Cell.Int32(4)))

  private def checked(sql: String, expected: List[Vector[Cell]], rTable: Dataset[Row]): Unit =
    val (rows, _) = duckPaths(sql, tables(rTable))
    rows shouldBe expected

  "NOT EXISTS with a null outer key" should "keep the null-key row and match DuckDB" in {
    checked(
      "select l.lid from l where not exists (select 1 from r where r.k = l.k) order by l.lid",
      allLids,
      r,
    )
  }

  it should "keep the null-key row with an extra inequality too" in {
    checked(
      "select l.lid from l where not exists " +
        "(select 1 from r where r.k = l.k and r.v <> l.v) order by l.lid",
      allLids,
      r,
    )
  }

  it should "keep every outer row when the inner table is empty" in {
    checked(
      "select l.lid from l where not exists (select 1 from r where r.k = l.k) order by l.lid",
      allLids,
      rEmpty,
    )
  }

  "NOT IN" should "keep its three-valued null rules" in {
    checked(
      "select l.lid from l where l.k not in (select k from r) order by l.lid",
      List.empty[Vector[Cell]],
      r,
    )
    checked(
      "select l.lid from l where l.k not in (select k from r) order by l.lid",
      nonNullLids,
      rClean,
    )
    checked(
      "select l.lid from l where l.k not in (select k from r) order by l.lid",
      allLids,
      rEmpty,
    )
    checked(
      "select l.lid from l where l.k not in " +
        "(select k from r group by k having count(*) > 99) order by l.lid",
      allLids,
      rClean,
    )
  }

  "correlated NOT IN with a null outer value" should "drop only the null-key row" in {
    checked(
      "select l.lid from l where l.k not in " +
        "(select r.k from r where r.v = l.v) order by l.lid",
      nonNullLids,
      r,
    )
  }

end TestSqlNotExistsNullOuterKey
