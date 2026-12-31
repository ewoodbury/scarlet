package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/** `*` is the columns of `FROM`, without the ones that a `WHERE` computes on the way. */
final class TestSqlStarAfterWhere extends AnyFlatSpec with SqlQueryCheck:

  private val rows = 40
  private val input: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.longs("id", Array.tabulate(rows)(_.toLong)),
        WideInput.nullableInts(
          "v",
          Array.tabulate(rows)(i => i * 7 % 40 - 9),
          Array.tabulate(rows)(_ % 6 != 2),
        ),
        WideInput.strings("u", Array.tabulate(rows)(i => s"c${i % 4}")),
      ),
      2,
    ),
    "s" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.longs("id", Array.tabulate(20)(_ * 2L)),
        WideInput.ints("w", Array.tabulate(20)(i => i * 5 % 17)),
      ),
      1,
    ),
  )

  private val conditions = List(
    "abs(v) > 20",
    "v + 1 > 25",
    "v > 25 or id < 3",
    "not (v > 5 or id < 3)",
    "coalesce(v, 0) > 25",
    "case when v > 3 then v * 2 else 0 end > 40",
    "v * 2 > 50 and u = 'c1'",
    "upper(u) = 'C1'",
    "v in (select w from s)",
    "v not in (select w from s)",
    "exists (select 1 from s where s.id = t.id and s.w > 4)",
    "v > (select avg(w) from s)",
  )

  "a star" should "leave out what WHERE computed" in {
    conditions.foreach { condition =>
      val statements = List(
        s"select * from t where $condition order by id",
        s"select *, id + 1 as next from t where $condition order by id",
        s"select * from (select id, v, u from t) t where $condition order by id",
        s"with q as (select * from t where $condition) select * from q order by id",
      )
      statements.foreach(statement => withClue(statement)(duckPaths(statement, input)))
    }
  }

  it should "have the same width in a DISTINCT and a UNION" in {
    List(
      "select distinct * from t where abs(v) > 20 order by id",
      "select * from t where abs(v) > 20 union all select * from t where id < 3 order by id",
    ).foreach(statement => withClue(statement)(duckPaths(statement, input)))
  }
