package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1105: `SELECT DISTINCT` over computed expressions — arithmetic, `CASE`, casts and
 * string functions — with `NULL`s and duplicates, ordered on the distinct columns, with
 * `LIMIT`/`OFFSET`, and inside derived tables. Plain-column distinct and `ORDER BY` on selected
 * columns were covered in 915; this suite takes the computed-expression forms. Every query runs
 * through [[SqlQueryCheck.agreePaths]] except shapes Scarlet refuses by name, pinned with
 * [[SqlQueryCheck.refused]].
 */
final class TestDistinctExpressions1105 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
      WideInput.nullableInts(
        "k",
        Array(1, 1, 2, 2, 3, 0, 4, 1),
        Array(true, true, true, true, true, false, true, true),
      ),
      WideInput.ints("v", Array(10, 20, 5, 15, 100, 7, 50, 30)),
      WideInput.nullableStrings(
        "name",
        Array("apple", "Apple", "banana", "Banana", "cherry", "cherry", "date", "x"),
        Array(true, true, true, true, true, true, true, false),
      ),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] = Map("t" -> t)

  private def ints(values: Int*): List[Vector[Cell]] =
    values.toList.map(value => Vector(Cell.Int32(value)))

  "a distinct over an arithmetic expression" should "dedupe and keep the null" in {
    agreePaths(
      "select distinct k + 1 from t order by 1 asc nulls last",
      List(
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(5)),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "a distinct over integer division" should "keep the quotients" in {
    // `/` divides as a float, matching DuckDB: 8 distinct quotients.
    agreePaths(
      "select distinct v / 10 from t order by 1 asc",
      List(
        Vector(Cell.Float64(0.5)),
        Vector(Cell.Float64(0.7)),
        Vector(Cell.Float64(1.0)),
        Vector(Cell.Float64(1.5)),
        Vector(Cell.Float64(2.0)),
        Vector(Cell.Float64(3.0)),
        Vector(Cell.Float64(5.0)),
        Vector(Cell.Float64(10.0)),
      ),
      tables,
    )
  }

  "a distinct over a case flag" should "keep both flags" in {
    agreePaths(
      "select distinct case when v > 20 then 1 else 0 end from t order by 1 asc",
      ints(0, 1),
      tables,
    )
  }

  "a distinct over upper" should "fold case and keep the null" in {
    agreePaths(
      "select distinct upper(name) from t order by 1 asc nulls last",
      List(
        Vector(Cell.Utf8("APPLE")),
        Vector(Cell.Utf8("BANANA")),
        Vector(Cell.Utf8("CHERRY")),
        Vector(Cell.Utf8("DATE")),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "a distinct over length" should "keep the lengths and the null" in {
    agreePaths(
      "select distinct length(name) from t order by 1 asc nulls last",
      List(Vector(Cell.Int32(4)), Vector(Cell.Int32(5)), Vector(Cell.Int32(6)), Vector(Cell.Null)),
      tables,
    )
  }

  "a distinct over a cast to bigint" should "keep the null" in {
    agreePaths(
      "select distinct cast(k as bigint) from t order by 1 asc nulls last",
      List(
        Vector(Cell.Int64(1L)),
        Vector(Cell.Int64(2L)),
        Vector(Cell.Int64(3L)),
        Vector(Cell.Int64(4L)),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "a distinct over two expressions" should "keep every pair" in {
    agreePaths(
      "select distinct k, v / 10 from t order by 1 asc nulls last, 2 asc",
      List(
        Vector(Cell.Int32(1), Cell.Float64(1.0)),
        Vector(Cell.Int32(1), Cell.Float64(2.0)),
        Vector(Cell.Int32(1), Cell.Float64(3.0)),
        Vector(Cell.Int32(2), Cell.Float64(0.5)),
        Vector(Cell.Int32(2), Cell.Float64(1.5)),
        Vector(Cell.Int32(3), Cell.Float64(10.0)),
        Vector(Cell.Int32(4), Cell.Float64(5.0)),
        Vector(Cell.Null, Cell.Float64(0.7)),
      ),
      tables,
    )
  }

  "a distinct over a case with a null branch" should "map the null to -1" in {
    agreePaths(
      "select distinct case when k is null then -1 else k end from t order by 1 asc",
      ints(-1, 1, 2, 3, 4),
      tables,
    )
  }

  "a distinct with a limit" should "keep the first rows" in {
    agreePaths(
      "select distinct k + 1 from t order by 1 asc nulls last limit 2",
      ints(2, 3),
      tables,
    )
    agreePaths(
      "select distinct k + 1 from t order by 1 asc nulls last limit 2 offset 2",
      ints(4, 5),
      tables,
    )
  }

  "a distinct over an empty filter" should "keep no rows" in {
    agreePaths(
      "select distinct k from t where k > 100 order by 1 asc nulls last",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "a distinct over a cast to double" should "keep the values" in {
    agreePaths(
      "select distinct cast(v as double) from t order by 1 asc",
      List(
        Vector(Cell.Float64(5.0)),
        Vector(Cell.Float64(7.0)),
        Vector(Cell.Float64(10.0)),
        Vector(Cell.Float64(15.0)),
        Vector(Cell.Float64(20.0)),
        Vector(Cell.Float64(30.0)),
        Vector(Cell.Float64(50.0)),
        Vector(Cell.Float64(100.0)),
      ),
      tables,
    )
  }

  "a distinct over a subtraction" should "keep the shifted values" in {
    agreePaths(
      "select distinct v - 10 from t order by 1 asc",
      ints(-5, -3, 0, 5, 10, 20, 40, 90),
      tables,
    )
  }

  "a distinct over a string and a key" should "keep the pairs" in {
    agreePaths(
      "select distinct upper(name), k from t order by 1 asc nulls last, 2 asc nulls last",
      List(
        Vector(Cell.Utf8("APPLE"), Cell.Int32(1)),
        Vector(Cell.Utf8("BANANA"), Cell.Int32(2)),
        Vector(Cell.Utf8("CHERRY"), Cell.Int32(3)),
        Vector(Cell.Utf8("CHERRY"), Cell.Null),
        Vector(Cell.Utf8("DATE"), Cell.Int32(4)),
        Vector(Cell.Null, Cell.Int32(1)),
      ),
      tables,
    )
  }

  "a distinct over a derived table" should "dedupe the computed key" in {
    agreePaths(
      "select distinct k + 1 as n from (select k, v, name from t) as d order by 1 asc nulls last",
      List(
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(5)),
        Vector(Cell.Null),
      ),
      tables,
    )
  }

  "a distinct over a joined derived table" should "keep the joined keys" in {
    // The join multiplies n = 2 (two t rows with k = 2), so the outer query returns 2 twice.
    agreePaths(
      "select n from (select distinct k + 1 as n from t) d join t t2 on t2.k = d.n order by n asc nulls last",
      ints(2, 2, 3, 4),
      tables,
    )
  }
