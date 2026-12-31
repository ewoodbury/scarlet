package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/** A bare `NULL` in a select list, alone and beside the other sides of a set operation. */
class TestNullSelectItem extends AnyFlatSpec with Matchers with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 2, 3)),
        WideInput.strings("s", Array("a", "b", "b", "c")),
        WideInput.doubles("x", Array(1.5, 2.5, -1.0, 0.0)),
        WideInput.nullableDates("d", Array(19782, 0, 19800, 5), Array(true, false, true, true)),
      ),
      2,
    ),
  )

  private def agree(queries: String*): Unit =
    queries.foreach(sql => withClue(sql)(duckPaths(sql, tables)))

  "a bare NULL" should "be a column of nulls" in {
    agree(
      "select k, null as n from t order by k, s",
      "select null as n, k, null as m from t where k > 1 order by k",
      "select k, null as n, count(*) as c from t group by k order by k",
      "select null as n, avg(x) as a from t",
    )
  }

  it should "take the kind of the other sides of a set operation" in {
    agree(
      "select k, s, x, d from t union all select k, null, null, null from t " +
        "order by k, s nulls last, x nulls last, d nulls last",
      "select k, null as s, null as x, null as d from t union all select k, s, x, d from t " +
        "order by k, s nulls last, x nulls last, d nulls last",
      "select s from t union select null from t order by s nulls last",
      "select null as s from t union all select null from t union all select s from t order by s nulls last",
      "select null as s from t union all select null from t",
      "select s from t except select null from t order by s",
      "select s from (select s from t union all select null from t) q intersect select null from t",
    )
  }

  it should "stand for the keys that a level of totals leaves out" in {
    agree(
      "with r as (select k, s, x from t) select k, s, 0 as g, avg(x) as a from r group by k, s " +
        "union all select k, null as s, 1 as g, avg(x) as a from r group by k " +
        "union all select null as k, null as s, 2 as g, avg(x) as a from r " +
        "order by g, k nulls last, s nulls last",
    )
  }
