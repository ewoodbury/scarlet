package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1382: equi-joins on mixed key types against the DuckDB oracle through
 * [[SqlQueryCheck.duckPaths]]: INNER, LEFT and FULL joins on single and two-column keys of mixed
 * types (INT/BIGINT, INT/DECIMAL, INT/DOUBLE, VARCHAR with a CAST of INT, DATE with CAST(TIMESTAMP
 * AS DATE)), with NULL keys, duplicate keys on both sides, and an empty side. Grouped counts pin
 * missing matches. Mismatches and refusals stay `pending` with DuckDB's answer recorded in a
 * comment; no production code changed.
 */
final class TestDifferentialMixedJoinKeys1382 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def cells(name: String, kind: ColumnKind, values: Vector[Cell]): WideInput =
    DifferentialFixtures.input(name, kind, values)

  private val intA: Map[String, Dataset[Row]] =
    Map(
      "a" -> DatasetPlans.ofColumns(
        Vector(
          cells(
            "k",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3), Cell.Int32(1), Cell.Null),
          ),
          cells(
            "v",
            ColumnKind.Int32,
            Vector(Cell.Int32(10), Cell.Int32(20), Cell.Int32(30), Cell.Int32(40), Cell.Int32(50)),
          ),
        ),
        2,
      ),
      "b" -> DatasetPlans.ofColumns(
        Vector(
          cells(
            "k",
            ColumnKind.Int64,
            Vector(Cell.Int64(1L), Cell.Int64(2L), Cell.Int64(4L), Cell.Int64(2L)),
          ),
          cells(
            "p",
            ColumnKind.Int64,
            Vector(Cell.Int64(100L), Cell.Int64(200L), Cell.Int64(300L), Cell.Int64(400L)),
          ),
        ),
        2,
      ),
    )

  private val intDecimal: Map[String, Dataset[Row]] =
    Map(
      "a" -> DatasetPlans.ofColumns(
        Vector(
          cells("k", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3))),
          cells("v", ColumnKind.Int32, Vector(Cell.Int32(10), Cell.Int32(20), Cell.Int32(30))),
        ),
        2,
      ),
      "b" -> DatasetPlans.ofColumns(
        Vector(
          cells(
            "k",
            ColumnKind.Decimal(10, 0),
            Vector(Cell.Decimal(10, 0, 1L), Cell.Decimal(10, 0, 2L), Cell.Decimal(10, 0, 4L)),
          ),
          cells("p", ColumnKind.Int32, Vector(Cell.Int32(100), Cell.Int32(200), Cell.Int32(300))),
        ),
        2,
      ),
    )

  private val intDouble: Map[String, Dataset[Row]] =
    Map(
      "a" -> DatasetPlans.ofColumns(
        Vector(
          cells("k", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3))),
          cells("v", ColumnKind.Int32, Vector(Cell.Int32(10), Cell.Int32(20), Cell.Int32(30))),
        ),
        2,
      ),
      "b" -> DatasetPlans.ofColumns(
        Vector(
          cells(
            "k",
            ColumnKind.Float64,
            Vector(Cell.Float64(1.0), Cell.Float64(1.5), Cell.Float64(2.0)),
          ),
          cells("p", ColumnKind.Int32, Vector(Cell.Int32(100), Cell.Int32(150), Cell.Int32(200))),
        ),
        2,
      ),
    )

  private val textCast: Map[String, Dataset[Row]] =
    Map(
      "a" -> DatasetPlans.ofColumns(
        Vector(
          cells("k", ColumnKind.Utf8, Vector(Cell.Utf8("1"), Cell.Utf8("2"), Cell.Utf8("3"))),
          cells("v", ColumnKind.Int32, Vector(Cell.Int32(10), Cell.Int32(20), Cell.Int32(30))),
        ),
        2,
      ),
      "b" -> DatasetPlans.ofColumns(
        Vector(
          cells("k", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(4))),
          cells("p", ColumnKind.Int32, Vector(Cell.Int32(100), Cell.Int32(200), Cell.Int32(300))),
        ),
        2,
      ),
    )

  private val dateTs: Map[String, Dataset[Row]] =
    Map(
      "a" -> DatasetPlans.ofColumns(
        Vector(
          cells(
            "d",
            ColumnKind.Date,
            Vector(
              Cell.Date(DifferentialFixtures.day("2024-01-01")),
              Cell.Date(DifferentialFixtures.day("2024-01-02")),
              Cell.Date(DifferentialFixtures.day("2024-01-03")),
            ),
          ),
          cells("v", ColumnKind.Int32, Vector(Cell.Int32(10), Cell.Int32(20), Cell.Int32(30))),
        ),
        2,
      ),
      "b" -> DatasetPlans.ofColumns(
        Vector(
          cells(
            "t",
            ColumnKind.Timestamp,
            Vector(
              Cell.Timestamp(DifferentialFixtures.micros("2024-01-01T00:00:00")),
              Cell.Timestamp(DifferentialFixtures.micros("2024-01-02T12:30:00")),
              Cell.Timestamp(DifferentialFixtures.micros("2024-01-04T00:00:00")),
            ),
          ),
          cells("p", ColumnKind.Int32, Vector(Cell.Int32(100), Cell.Int32(200), Cell.Int32(300))),
        ),
        2,
      ),
    )

  private val twoKey: Map[String, Dataset[Row]] =
    Map(
      "a" -> DatasetPlans.ofColumns(
        Vector(
          cells("k", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(2))),
          cells("s", ColumnKind.Utf8, Vector(Cell.Utf8("x"), Cell.Utf8("y"), Cell.Utf8("x"))),
          cells("v", ColumnKind.Int32, Vector(Cell.Int32(10), Cell.Int32(20), Cell.Int32(30))),
        ),
        2,
      ),
      "b" -> DatasetPlans.ofColumns(
        Vector(
          cells("k", ColumnKind.Int64, Vector(Cell.Int64(1L), Cell.Int64(1L), Cell.Int64(2L))),
          cells("s", ColumnKind.Utf8, Vector(Cell.Utf8("x"), Cell.Utf8("y"), Cell.Utf8("y"))),
          cells(
            "p",
            ColumnKind.Int64,
            Vector(Cell.Int64(100L), Cell.Int64(200L), Cell.Int64(300L)),
          ),
        ),
        2,
      ),
    )

  private val intEmpty: Map[String, Dataset[Row]] =
    Map(
      "a" -> DatasetPlans.ofColumns(
        Vector(
          cells("k", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(2))),
          cells("v", ColumnKind.Int32, Vector(Cell.Int32(10), Cell.Int32(20))),
        ),
        2,
      ),
      "b" -> DatasetPlans.ofColumns(
        Vector(
          cells("k", ColumnKind.Int64, Vector.empty),
          cells("p", ColumnKind.Int64, Vector.empty),
        ),
        1,
      ),
    )

  private def agree(sql: String, input: Map[String, Dataset[Row]]): Unit =
    val (scarlet, _) = duckPaths(sql, input)
    val _ = scarlet

  "inner join" should "agree on INT with BIGINT, with duplicate and NULL keys" in {
    agree(
      "select a.k, a.v, b.p from a join b on a.k = b.k order by a.k, a.v, b.p",
      intA,
    )
  }

  it should "agree on INT with DECIMAL(10, 0)" in {
    agree("select a.k, a.v, b.p from a join b on a.k = b.k order by a.k, a.v, b.p", intDecimal)
  }

  it should "agree on INT with DOUBLE, matching 1 with 1.0 and 2 with 2.0 but not 1.5" in {
    // Finding (1382): Float64 join keys are refused ("a join key must be an int, a long, ...,
    // found Int32 and Float64"). DuckDB answers 2 rows: (1, 10, 100), (2, 20, 200).
    pending
    agree("select a.k, a.v, b.p from a join b on a.k = b.k order by a.k, a.v, b.p", intDouble)
  }

  it should "agree on VARCHAR with a CAST of INT" in {
    // Finding (1382): CAST in a join ON clause refuses with "that SQL syntax is not supported".
    // DuckDB answers 2 rows: (1, 10, 100), (2, 20, 200).
    pending
    agree(
      "select a.k, a.v, b.p from a join b on a.k = cast(b.k as varchar) order by a.k, a.v, b.p",
      textCast,
    )
  }

  it should "agree on DATE with CAST(TIMESTAMP AS DATE)" in {
    // Finding (1382): CAST in a join ON clause refuses with "that SQL syntax is not supported".
    // DuckDB answers 2 rows: (2024-01-01, 10, 100), (2024-01-02, 20, 200).
    pending
    agree(
      "select a.d, a.v, b.p from a join b on a.d = cast(b.t as date) order by a.d, a.v, b.p",
      dateTs,
    )
  }

  it should "agree on a two-column INT/BIGINT and VARCHAR key" in {
    agree(
      "select a.k, a.s, a.v, b.p from a join b on a.k = b.k and a.s = b.s order by a.k, a.s, a.v, b.p",
      twoKey,
    )
  }

  it should "agree on an empty right side" in {
    agree("select a.k, a.v, b.p from a join b on a.k = b.k order by a.k, a.v", intEmpty)
  }

  "left join" should "agree on INT with BIGINT, keeping unmatched probes" in {
    agree(
      "select a.k, a.v, b.p from a left join b on a.k = b.k order by a.k, a.v, b.p",
      intA,
    )
  }

  it should "agree on INT with DECIMAL(10, 0)" in {
    agree(
      "select a.k, a.v, b.p from a left join b on a.k = b.k order by a.k, a.v, b.p",
      intDecimal,
    )
  }

  it should "agree on INT with DOUBLE" in {
    // Finding (1382): Float64 join keys are refused ("a join key must be an int, a long, ...,
    // found Int32 and Float64"). DuckDB answers 3 rows: (1, 10, 100), (2, 20, 200), (3, 30, NULL).
    pending
    agree("select a.k, a.v, b.p from a left join b on a.k = b.k order by a.k, a.v, b.p", intDouble)
  }

  it should "agree on VARCHAR with a CAST of INT" in {
    // Finding (1382): CAST in a join ON clause refuses with "that SQL syntax is not supported".
    // DuckDB answers 3 rows: (1, 10, 100), (2, 20, 200), (3, 30, NULL).
    pending
    agree(
      "select a.k, a.v, b.p from a left join b on a.k = cast(b.k as varchar) order by a.k, a.v, b.p",
      textCast,
    )
  }

  it should "agree on DATE with CAST(TIMESTAMP AS DATE)" in {
    // Finding (1382): CAST in a join ON clause refuses with "that SQL syntax is not supported".
    // DuckDB answers 3 rows: (2024-01-01, 10, 100), (2024-01-02, 20, 200), (2024-01-03, 30, NULL).
    pending
    agree(
      "select a.d, a.v, b.p from a left join b on a.d = cast(b.t as date) order by a.d, a.v, b.p",
      dateTs,
    )
  }

  it should "agree on an empty right side" in {
    agree("select a.k, a.v, b.p from a left join b on a.k = b.k order by a.k, a.v", intEmpty)
  }

  "full join" should "agree on INT with BIGINT" in {
    agree(
      "select a.k, a.v, b.p from a full join b on a.k = b.k order by a.k, a.v, b.p",
      intA,
    )
  }

  it should "agree on INT with DOUBLE" in {
    // Finding (1382): FULL joins refuse with "JOIN is not supported". DuckDB answers 4 rows: (1,
    // 10, 100), (2, 20, 200), (3, 30, NULL), (NULL, NULL, 150).
    pending
    agree("select a.k, a.v, b.p from a full join b on a.k = b.k order by a.k, a.v, b.p", intDouble)
  }

  it should "agree on DATE with CAST(TIMESTAMP AS DATE)" in {
    // Finding (1382): FULL joins refuse with "JOIN is not supported". DuckDB answers 4 rows:
    // (2024-01-01, 10, 100), (2024-01-02, 20, 200), (2024-01-03, 30, NULL), (NULL, NULL, 300).
    pending
    agree(
      "select a.d, a.v, b.p from a full join b on a.d = cast(b.t as date) order by a.d, a.v, b.p",
      dateTs,
    )
  }

  "grouped counts" should "agree on INT with BIGINT" in {
    agree(
      "select a.k, count(*) as n from a join b on a.k = b.k group by a.k order by a.k",
      intA,
    )
  }

  it should "agree on INT with DOUBLE" in {
    // Finding (1382): Float64 join keys are refused ("a join key must be an int, a long, ...,
    // found Int32 and Float64"). DuckDB answers (1, 1), (2, 1).
    pending
    agree(
      "select a.k, count(*) as n from a join b on a.k = b.k group by a.k order by a.k",
      intDouble,
    )
  }

  it should "agree on DATE with CAST(TIMESTAMP AS DATE)" in {
    // Finding (1382): CAST in a join ON clause refuses with "that SQL syntax is not supported".
    // DuckDB answers (2024-01-01, 1), (2024-01-02, 1).
    pending
    agree(
      "select a.d, count(*) as n from a join b on a.d = cast(b.t as date) group by a.d order by a.d",
      dateTs,
    )
  }
