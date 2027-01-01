package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 994: correlated `EXISTS`/`NOT EXISTS` with inequality and disjunction residuals
 * against the DuckDB oracle through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row
 * path, DuckDB). Only `<>` residuals (handled by `SqlExists.keep`) and inner-column residuals
 * (filtered before the exists step) already agree. `<`, `<=`, `>`, `BETWEEN`, `OR` and scaled
 * residuals are refused by name (`exists needs one outer column`): carrying the comparison
 * operator through needs `SqlFrom.existsFrame`, which is reserved. Inner joins, derived tables
 * and aggregates with `HAVING` are refused by name in the binder; `EXISTS` under an outer `OR`
 * agrees when the residual is an equality. DuckDB-expected rows for the refused forms are listed
 * in the assignment's Results. NULLs, empty inputs, and duplicate keys are included.
 */
final class TestExistsInequalityResiduals994 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "a" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("id", Array(1, 2, 3, 4, 5, 6, 7), Array.fill(7)(true)),
        WideInput.nullableInts(
          "k",
          Array(1, 1, 2, 2, 3, 0, 1),
          Array(true, true, true, true, true, false, true),
        ),
        WideInput.nullableInts("amt", Array(10, 20, 15, 25, 5, 30, 15), Array.fill(7)(true)),
      ),
      1,
    ),
    "b" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "k",
          Array(1, 1, 2, 2, 3, 1, 0, 2),
          Array(true, true, true, true, true, true, false, true),
        ),
        WideInput.nullableInts(
          "v",
          Array(5, 15, 20, 25, 10, 20, 10, 0),
          Array(true, true, true, true, true, true, true, false),
        ),
        WideInput
          .nullableInts("w", Array(100, 200, 300, 400, 500, 600, 700, 800), Array.fill(8)(true)),
      ),
      1,
    ),
    "c" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 2, 3), Array.fill(3)(true)),
        WideInput.ofCells(
          ColumnField("flag", ColumnKind.Bool),
          Vector(Cell.Bool(true), Cell.Bool(false), Cell.Bool(true)),
        ),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableInts("v", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableInts("w", Array.emptyIntArray, Array.emptyBooleanArray),
      ),
      1,
    ),
  )

  private def ids(rows: Int*): List[Vector[Cell]] = rows.toList.map(id => Vector(Cell.Int32(id)))

  "exists" should "match on equality plus a not-equal residual" in {
    val _ = agreePaths(
      "select a.id from a where exists " +
        "(select 1 from b where b.k = a.k and b.v <> a.amt) order by a.id",
      ids(1, 2, 3, 4, 5, 7),
      tables,
    )
  }

  it should "match on equality plus a residual comparing two inner columns" in {
    val _ = agreePaths(
      "select a.id from a where exists " +
        "(select 1 from b where b.k = a.k and b.w > b.v * 10) order by a.id",
      ids(1, 2, 3, 4, 5, 7),
      tables,
    )
  }

  "not exists" should "match on equality alone" in {
    val _ = agreePaths(
      "select a.id from a where not exists (select 1 from b where b.k = a.k) order by a.id",
      ids(6),
      tables,
    )
  }

  "exists" should "refuse a less-than residual" in {
    refused(
      "select a.id from a where exists " +
        "(select 1 from b where b.k = a.k and b.v < a.amt) order by a.id",
      "exists needs one outer column",
      tables,
    )
  }

  it should "refuse a less-than-or-equal residual" in {
    refused(
      "select a.id from a where exists " +
        "(select 1 from b where b.k = a.k and b.v <= a.amt) order by a.id",
      "exists needs one outer column",
      tables,
    )
  }

  it should "refuse a greater-than residual" in {
    refused(
      "select a.id from a where exists " +
        "(select 1 from b where b.k = a.k and b.v > a.amt) order by a.id",
      "exists needs one outer column",
      tables,
    )
  }

  it should "refuse a BETWEEN residual" in {
    refused(
      "select a.id from a where exists " +
        "(select 1 from b where b.k = a.k and b.v between 5 and a.amt) order by a.id",
      "exists needs one outer column",
      tables,
    )
  }

  it should "refuse an OR residual" in {
    refused(
      "select a.id from a where exists " +
        "(select 1 from b where b.k = a.k and (b.v < a.amt or b.w > 500)) order by a.id",
      "exists needs one outer column",
      tables,
    )
  }

  it should "refuse a residual against a scaled outer column" in {
    refused(
      "select a.id from a where exists " +
        "(select 1 from b where b.k = a.k and b.w > a.amt * 10) order by a.id",
      "exists needs one outer column",
      tables,
    )
  }

  "not exists" should "refuse a less-than residual" in {
    refused(
      "select a.id from a where not exists " +
        "(select 1 from b where b.k = a.k and b.v < a.amt) order by a.id",
      "exists needs one outer column",
      tables,
    )
  }

  "exists" should "refuse an inner join" in {
    refused(
      "select a.id from a where exists " +
        "(select 1 from b join c on c.k = b.k where b.k = a.k and b.v < a.amt) order by a.id",
      "JOIN is not supported",
      tables,
    )
  }

  it should "refuse a derived table" in {
    refused(
      "select a.id from a where exists " +
        "(select 1 from (select k, v from b) d where d.k = a.k and d.v < a.amt) order by a.id",
      "a parenthesized query is not supported",
      tables,
    )
  }

  it should "refuse an aggregate with HAVING" in {
    refused(
      "select a.id from a where exists " +
        "(select 1 from b where b.k = a.k group by b.k having max(b.v) > a.amt) order by a.id",
      "that SQL syntax is not supported",
      tables,
    )
  }

  it should "refuse a residual over an empty inner side" in {
    refused(
      "select a.id from a where exists " +
        "(select 1 from empty where empty.k = a.k and empty.v < a.amt) order by a.id",
      "exists needs one outer column",
      tables,
    )
  }

  "not exists" should "refuse a residual followed by grouping" in {
    refused(
      "select a.k, count(*) from a where not exists " +
        "(select 1 from b where b.k = a.k and b.v < a.amt) group by a.k order by a.k",
      "exists needs one outer column",
      tables,
    )
  }

  "exists" should "refuse an inequality residual inside an OR" in {
    // The refusal is caused by the inner inequality residual `b.v < a.amt`, not by the
    // outer OR: an equality residual under the same OR agrees with DuckDB (see below).
    refused(
      "select a.id from a where exists " +
        "(select 1 from b where b.k = a.k and b.v < a.amt) or a.amt > 28 order by a.id",
      "exists needs one outer column",
      tables,
    )
  }

  it should "agree with DuckDB for an equality residual inside an OR" in {
    agreePaths(
      "select a.id from a where exists " +
        "(select 1 from b where b.k = a.k) or a.amt > 28 order by a.id",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(5)),
        Vector(Cell.Int32(6)),
        Vector(Cell.Int32(7)),
      ),
      tables,
    )
  }
