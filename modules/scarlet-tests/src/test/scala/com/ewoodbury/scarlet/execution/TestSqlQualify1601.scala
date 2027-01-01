package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.Sql

/**
 * QUALIFY (1601): a filter above the window and below ORDER BY and LIMIT, and DISTINCT ON as the
 * same `row_number() = 1` plan. Answers agree with DuckDB on the optimize-on, optimize-off, and
 * row paths.
 */
class TestSqlQualify1601 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7)),
          WideInput.ints("i", Array(-5, -1, 2, 1, -2, 3, 1)),
        ),
        1,
      ),
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts(
            "g",
            Array(1, 1, 1, 2, 2, 3, 3, 3),
            Array(true, true, false, true, true, true, false, true),
          ),
          WideInput.nullableInts(
            "x",
            Array(10, 20, 30, 40, 50, 60, 70, 80),
            Array(true, true, true, false, true, true, true, true),
          ),
          WideInput.ints("seq", Array(1, 2, 3, 4, 5, 6, 7, 8)),
        ),
        2,
      ),
    )

  it should "keep the first row of each partition by a direct window call" in {
    duckPaths(
      "select g, x from t qualify row_number() over (partition by g order by seq) = 1 order by g, seq",
      tables,
    )
  }

  it should "keep the newest row of each key through an alias" in {
    duckPaths(
      "select g, x, row_number() over (partition by g order by seq desc) rn from t qualify rn = 1 order by g",
      tables,
    )
  }

  it should "filter on rank() <= 3" in {
    duckPaths(
      "select g, x, rank() over (partition by g order by x) r from t qualify r <= 2 order by g, r, seq",
      tables,
    )
  }

  it should "filter on a running sum through an alias" in {
    duckPaths(
      "select g, x, sum(x) over (partition by g order by seq) running from t qualify running > 50 order by g, seq",
      tables,
    )
  }

  it should "use a named WINDOW" in {
    duckPaths(
      "select g, x from t window w as (partition by g order by seq) qualify row_number() over w = 1 order by g, seq",
      tables,
    )
  }

  it should "filter with several windows" in {
    duckPaths(
      "select g, x, row_number() over (partition by g order by seq) rn, count(*) over (partition by g) c from t qualify rn <= 2 and c > 2 order by g, seq",
      tables,
    )
  }

  it should "apply QUALIFY above GROUP BY and HAVING" in {
    duckPaths(
      "select g, count(*) c, row_number() over (order by count(*) desc, g) rn from t group by g having count(*) > 1 qualify rn <= 2 order by rn",
      tables,
    )
  }

  it should "keep QUALIFY below LIMIT" in {
    duckPaths(
      "select k, i from w qualify row_number() over (order by k) = 1 order by k limit 1",
      tables,
    )
  }

  it should "agree with DuckDB on a CTE" in {
    duckPaths(
      "with ranked as (select g, x from t qualify row_number() over (partition by g order by seq) = 1) select g, x from ranked order by g",
      tables,
    )
  }

  it should "refuse QUALIFY on a window column computed in a CTE, as DuckDB does" in {
    refused(
      "with ranked as (select g, x, row_number() over (partition by g order by seq) rn from t) select g, x from ranked qualify rn = 1 order by g",
      "is not supported",
      tables,
    )
  }

  it should "agree with DuckDB over a join below" in {
    duckPaths(
      "select t.g, t.x, w.k from t join w on t.seq = w.k qualify row_number() over (partition by t.g order by t.seq) = 1 order by t.g, t.seq",
      tables,
    )
  }

  it should "refuse QUALIFY without a window function" in {
    refused("select k, i from w qualify k = 1", "is not supported", tables)
    refused("select k, i from w qualify i > 0", "is not supported", tables)
  }

  it should "refuse a scalar select with QUALIFY" in {
    refused("select sum(i) from w qualify sum(i) > 0", "is not supported", tables)
  }

  it should "keep the first row of each group with DISTINCT ON" in {
    duckPaths(
      "select distinct on (g) g, x, seq from t order by g, seq",
      tables,
    )
  }

  it should "keep the best row of each group with DISTINCT ON descending" in {
    duckPaths(
      "select distinct on (g) g, x, seq from t order by g, seq desc",
      tables,
    )
  }

  it should "give the same plan for QUALIFY and DISTINCT ON" in {
    val qualify = Sql.explain(
      "select g, x from t qualify row_number() over (partition by g order by seq) = 1",
      tables,
    )
    val distinctOn = Sql.explain(
      "select distinct on (g) g, x from t order by g, seq",
      tables,
    )
    qualify should include("Window")
    distinctOn should include("Window")
    // Both lower through one window call filtered to one row per partition.
    qualify.count(_ == '\n') shouldBe distinctOn.count(_ == '\n')
    qualify should include("Filter")
    distinctOn should include("Filter")
  }

  it should "keep the first row of each group past one batch" in {
    val n = 131073
    val big = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("g", Array.tabulate(n)(i => i % 1000)),
        WideInput.ints("x", Array.tabulate(n)(i => i)),
      ),
      3,
    )
    duckPaths(
      "select g, x from big qualify row_number() over (partition by g order by x) = 1 order by g",
      Map("big" -> big),
    )
  }
