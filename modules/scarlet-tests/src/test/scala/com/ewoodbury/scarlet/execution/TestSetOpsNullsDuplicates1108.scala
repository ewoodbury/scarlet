package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1108: `UNION`, `INTERSECT`, `EXCEPT` and their `ALL` forms over rows with `NULL`s,
 * exact duplicates and empty inputs, widening INTEGER/BIGINT/DOUBLE arms against each other.
 * Single-column nulls were pinned in 914 and int/long/decimal widening in 880; this suite takes
 * the double widening, two-column widening, and expression-arm forms. Every query runs through
 * [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB oracle).
 */
final class TestSetOpsNullsDuplicates1108 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val i: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts(
        "id",
        Array(1, 2, 2, 3, 0),
        Array(true, true, true, true, false),
      ),
    ),
    2,
  )

  private val l: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableLongs(
        "id",
        Array(1L, 2L, 4L, 0L),
        Array(true, true, true, false),
      ),
    ),
    2,
  )

  private val d: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableDoubles(
        "id",
        Array(1.5, 2.0, 2.0, 3.5, 0.0),
        Array(true, true, true, true, false),
      ),
    ),
    2,
  )

  private val p: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts(
        "k",
        Array(1, 1, 2, 0, 3),
        Array(true, true, true, false, true),
      ),
      WideInput.ints("v", Array(10, 10, 20, 30, 40)),
    ),
    2,
  )

  private val q: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.longs("k", Array(1L, 2L, 2L, 5L)),
      WideInput.ints("v", Array(10, 20, 20, 50)),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] = Map("i" -> i, "l" -> l, "d" -> d, "p" -> p, "q" -> q)

  // SqlUnion.align widens int/long and decimal families, but never to Float64: every int/double
  // or long/double arm pair below is refused "union column kinds disagree". DuckDB answers are
  // recorded in each pin.

  "a union of int and double" should "stay refused: DuckDB returns 1.0, 1.5, 2.0, 3.0, 3.5, null" in {
    refused(
      "select id from i union select id from d order by 1 asc nulls last",
      "union column kinds disagree",
      tables,
    )
  }

  "a union all of int and double" should "stay refused: DuckDB returns 10 rows" in {
    refused(
      "select id from i union all select id from d order by 1 asc nulls last",
      "union column kinds disagree",
      tables,
    )
  }

  "an intersect of int and double" should "stay refused: DuckDB returns 2.0, null" in {
    refused(
      "select id from i intersect select id from d order by 1 asc nulls last",
      "union column kinds disagree",
      tables,
    )
  }

  "an intersect all of int and double" should "stay refused: DuckDB returns 2.0, 2.0, null" in {
    refused(
      "select id from i intersect all select id from d order by 1 asc nulls last",
      "union column kinds disagree",
      tables,
    )
  }

  "an except of int and double" should "stay refused: DuckDB returns 1.0, 3.0" in {
    refused(
      "select id from i except select id from d order by 1 asc nulls last",
      "union column kinds disagree",
      tables,
    )
  }

  "an except all of int and double" should "stay refused: DuckDB returns 1.0, 3.0" in {
    refused(
      "select id from i except all select id from d order by 1 asc nulls last",
      "union column kinds disagree",
      tables,
    )
  }

  "a union of long and double" should "stay refused: DuckDB returns 1.0, 1.5, 2.0, 3.5, 4.0, null" in {
    refused(
      "select id from l union select id from d order by 1 asc nulls last",
      "union column kinds disagree",
      tables,
    )
  }

  "a union all of long and double" should "stay refused: DuckDB returns 9 rows" in {
    refused(
      "select id from l union all select id from d order by 1 asc nulls last",
      "union column kinds disagree",
      tables,
    )
  }

  "a union of pairs" should "widen the int key to long" in {
    agreePaths(
      "select k, v from p union select k, v from q order by 1 asc nulls last, 2 asc",
      List(
        Vector(Cell.Int64(1L), Cell.Int32(10)),
        Vector(Cell.Int64(2L), Cell.Int32(20)),
        Vector(Cell.Int64(3L), Cell.Int32(40)),
        Vector(Cell.Int64(5L), Cell.Int32(50)),
        Vector(Cell.Null, Cell.Int32(30)),
      ),
      tables,
    )
  }

  "a union all of pairs" should "keep every tuple copy" in {
    agreePaths(
      "select k, v from p union all select k, v from q order by 1 asc nulls last, 2 asc",
      List(
        Vector(Cell.Int64(1L), Cell.Int32(10)),
        Vector(Cell.Int64(1L), Cell.Int32(10)),
        Vector(Cell.Int64(1L), Cell.Int32(10)),
        Vector(Cell.Int64(2L), Cell.Int32(20)),
        Vector(Cell.Int64(2L), Cell.Int32(20)),
        Vector(Cell.Int64(2L), Cell.Int32(20)),
        Vector(Cell.Int64(3L), Cell.Int32(40)),
        Vector(Cell.Int64(5L), Cell.Int32(50)),
        Vector(Cell.Null, Cell.Int32(30)),
      ),
      tables,
    )
  }

  "an intersect of pairs" should "keep only the common tuples" in {
    agreePaths(
      "select k, v from p intersect select k, v from q order by 1 asc nulls last, 2 asc",
      List(
        Vector(Cell.Int64(1L), Cell.Int32(10)),
        Vector(Cell.Int64(2L), Cell.Int32(20)),
      ),
      tables,
    )
  }

  "an intersect all of pairs" should "keep the smaller multiplicity" in {
    agreePaths(
      "select k, v from p intersect all select k, v from q order by 1 asc nulls last, 2 asc",
      List(
        Vector(Cell.Int64(1L), Cell.Int32(10)),
        Vector(Cell.Int64(2L), Cell.Int32(20)),
      ),
      tables,
    )
  }

  "an except of pairs" should "keep the left-only tuples" in {
    agreePaths(
      "select k, v from p except select k, v from q order by 1 asc nulls last, 2 asc",
      List(
        Vector(Cell.Int64(3L), Cell.Int32(40)),
        Vector(Cell.Null, Cell.Int32(30)),
      ),
      tables,
    )
  }

  "an except all of pairs" should "subtract by multiplicity" in {
    agreePaths(
      "select k, v from p except all select k, v from q order by 1 asc nulls last, 2 asc",
      List(
        Vector(Cell.Int64(1L), Cell.Int32(10)),
        Vector(Cell.Int64(3L), Cell.Int32(40)),
        Vector(Cell.Null, Cell.Int32(30)),
      ),
      tables,
    )
  }

  "a union over an expression arm" should "widen the computed key to long" in {
    agreePaths(
      "select k + 1 from p union select k from q order by 1 asc nulls last",
      List(
        Vector(Cell.Int64(1L)),
        Vector(Cell.Int64(2L)),
        Vector(Cell.Int64(3L)),
        Vector(Cell.Int64(4L)),
        Vector(Cell.Int64(5L)),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "a union with an empty double arm" should "stay refused: DuckDB returns 1.5, 2.0, 3.5, null" in {
    refused(
      "select id from d union select id from i where id > 100 order by 1 asc nulls last",
      "union column kinds disagree",
      tables,
    )
  }

  "a union all with an empty double arm" should "stay refused: DuckDB returns the 5 double rows" in {
    refused(
      "select id from d union all select id from i where id > 100 order by 1 asc nulls last",
      "union column kinds disagree",
      tables,
    )
  }
