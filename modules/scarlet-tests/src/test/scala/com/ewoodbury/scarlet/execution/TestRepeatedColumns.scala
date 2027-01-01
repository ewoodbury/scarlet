package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/** Select lists that read one column twice, and counts of joined rows, which read no column. */
class TestRepeatedColumns extends AnyFlatSpec with Matchers with SqlQueryCheck:

  private def table(rows: Int, step: Int): Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.tabulate(rows)(identity)),
      WideInput.nullableInts(
        "k",
        Array.tabulate(rows)(row => row * step % 6),
        Array.tabulate(rows)(row => row % 7 != 2),
      ),
      WideInput.ints("v", Array.tabulate(rows)(row => row * 7 % 40 - 9)),
    ),
    3,
  )

  private val tables = Map("t" -> table(200, 3), "s" -> table(60, 5))

  "one count under two names" should "agree with DuckDB" in {
    duckPaths(
      "select k, count(*) as a, count(*) as b from t group by k order by k nulls last",
      tables,
    )
    duckPaths(
      "select k, count(*) as a, v, count(*) as b, count(*) as c from t group by k, v " +
        "order by k nulls last, v limit 20",
      tables,
    )
    duckPaths(
      "select k, sum(v) as a, k as l, sum(v) as b from t group by k order by k nulls last",
      tables,
    )
    duckPaths("select count(*) as a, count(*) as b from t", tables)
  }

  "one column under two names" should "agree with DuckDB" in {
    duckPaths("select v as a, id, v as b from t where v > 3 order by id", tables)
    duckPaths(
      "select k, a, a as b from (select k, sum(v) as a from t group by k) q order by k nulls last",
      tables,
    )
    duckPaths("select t.v as a, s.k, t.v as b from t join s on t.id = s.id order by t.id", tables)
  }

  it should "agree with DuckDB under an anti join" in {
    duckPaths(
      "select k, count(*) as a, count(*) as b from t where not exists " +
        "(select * from s where s.id = t.id) group by k order by k nulls last",
      tables,
    )
  }

  "a count of joined rows beside another" should "agree with DuckDB" in {
    val left = "(select count(*) as a from t, s where t.id = s.id and t.v > 3) x"
    val right = "(select count(*) as b from t, s where t.k = s.k) y"
    duckPaths(s"select a, b from $left, $right", tables)
    duckPaths(s"select a from $left, $right", tables)
    duckPaths(s"select a, b, c from $left, $right, (select count(*) as c from s) z", tables)
    duckPaths(
      "select x.a, s.v from (select count(*) as a from t join s on t.id = s.id and t.id < 9) x " +
        "join s on x.a = s.id",
      tables,
    )
  }

  it should "be zero when no row is joined" in {
    duckPaths(
      "select a, b from (select count(*) as a from t, s where t.id = s.id and t.v > 300) x, " +
        "(select count(*) as b from s) y",
      tables,
    )
  }
