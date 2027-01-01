package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/** Casts to integers and booleans, and `stddev` and `variance`, where a slip would not show. */
class TestCastSpreadEdges extends AnyFlatSpec with Matchers with SqlQueryCheck:

  private val rows = 24

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.tabulate(rows)(identity)),
        WideInput.ints("g", Array.tabulate(rows)(_ % 5)),
        WideInput.ints("z", Array.tabulate(rows)(_ % 3)),
        WideInput.longs("big", Array.tabulate(rows)(row => 3_000_000_000L * (row % 4 - 1))),
        WideInput.nullableInts(
          "n",
          Array.tabulate(rows)(_ * 3 - 20),
          Array.tabulate(rows)(_ % 4 != 1),
        ),
      ),
      3,
    ),
  )

  private val probes: Vector[String] = Vector(
    "select id, cast(cast(id as double) / z as int) as c from t where z > 0 order by id",
    "select id, cast(cast(id as double) / nullif(z, 0) as int) as c from t order by id",
    "select id, cast(cast(id as double) / nullif(z, 0) as bigint) as c from t order by id",
    "select id, case when z > 0 then cast(cast(id as double) / z as int) else -1 end as c from t order by id",
    "select id, cast(cast(big as double) as int) as c from t where big between -5 and 5 order by id",
    "select id, cast(cast(n as double) / 2 as int) as a, cast(cast(n as decimal(9, 1)) * 0.5 as int) as b from t order by id",
    "select id from t where cast(cast(n as double) / 4 as int) = 2 order by id",
    "select cast(cast(n as double) / 4 as int) as k, count(*) as c from t group by cast(cast(n as double) / 4 as int) order by k nulls last",
    "select id, try_cast(cast(big as double) as int) as c from t order by id",
    "select id, try_cast(cast(n as decimal(9, 1)) * 0.5 as int) as c from t order by id",
    "select stddev(n) as a, stddev_pop(n) as b, variance(n) as c, var_pop(n) as d from t",
    "select g, stddev_samp(n) as a, var_samp(big) as b, stddev(cast(n as double) / 3) as c, count(*) as d from t group by g order by g",
    "select g, stddev(n) as a, avg(n) as b, count(distinct z) as c, sum(n) as d from t group by g order by g",
    "select stddev(n) as a, count(distinct z) as c, min(n) as d from t",
    "select stddev(n) as a, var_pop(n) as b from t where id < 0",
    "select g, stddev(n) as a, var_pop(n) as b from t where id < 6 group by g order by g",
    "select g, stddev(n) filter (where z = 1) as a from t group by g order by g",
    "select g, stddev(n) / avg(n) as r from t group by g having avg(n) <> 0 and stddev(n) > 1 order by g",
    "select g, z, stddev(n) as a from t group by rollup(g, z) order by g nulls last, z nulls last",
  )

  private val words =
    Vector(
      "true",
      "FALSE",
      "t",
      "F",
      "yes",
      "No",
      "y",
      "N",
      "on",
      "off",
      "1",
      "0",
      " true",
      "",
      "2",
    )

  "casts, stddev and variance" should "agree with DuckDB at the edges" in {
    probes.foreach(sql => withClue(sql)(duckPaths(sql, tables)))
  }

  "a text" should "be a boolean when DuckDB reads it as one" in {
    words.foreach { word =>
      val sql = "select id, try_cast(x as boolean) as b from (select id, case when id = 0 then " +
        s"'$word' else 'true' end as x from t) s where id < 2 order by id"
      withClue(sql)(duckPaths(sql, tables))
    }
  }
