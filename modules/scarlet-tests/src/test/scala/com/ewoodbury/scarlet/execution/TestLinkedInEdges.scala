package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.Sql

/** `IN` linked to the outer row as a value, and repeated output names, at their edges. */
class TestLinkedInEdges extends AnyFlatSpec with Matchers with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "o" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.tabulate(24)(identity)),
        WideInput.nullableInts("k", Array.tabulate(24)(_ % 5), Array.tabulate(24)(_ % 7 != 3)),
        WideInput.nullableInts("v", Array.tabulate(24)(_ % 4), Array.tabulate(24)(_ % 6 != 5)),
        WideInput.longs("w", Array.tabulate(24)(row => (row % 4).toLong)),
      ),
      3,
    ),
    "u" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array.tabulate(15)(_ % 4), Array.tabulate(15)(_ % 8 != 6)),
        WideInput.nullableInts("v", Array.tabulate(15)(_ % 3), Array.tabulate(15)(_ % 9 != 4)),
        WideInput.longs(
          "big",
          Array.tabulate(15)(row => if row % 5 == 0 then 4_294_967_297L else (row % 3).toLong),
        ),
      ),
      2,
    ),
  )

  private val subqueries: Vector[String] = Vector(
    "o.v in (select u.k from u where u.k = o.k)",
    "o.v not in (select u.k from u where u.k = o.k)",
    "o.k in (select u.k from u where u.k = o.k)",
    "o.v in (select u.v from u where u.k = o.k)",
    "o.v not in (select u.v from u where u.k = o.k)",
    "o.v not in (select u.v from u where u.k = o.v)",
    "o.v in (select u.big from u where u.k = o.k)",
    "o.v not in (select u.big from u where u.k = o.k)",
    "o.w in (select u.v from u where u.k = o.k)",
    "cast(o.v as decimal(5, 2)) in (select cast(u.v as decimal(5, 1)) * 0.5 from u where u.k = o.k)",
    "o.v in (select u.v + 1 from u where u.k = o.k and u.v > 0)",
    "o.v in (select u.v from u where u.k = o.k and u.v > 99)",
    "o.v not in (select u.v from u where u.k = o.k and u.v > 99)",
    "o.v in (select distinct u.v from u where u.k = o.k)",
    "cast(o.v as varchar) in (select cast(u.v as varchar) from u where u.k = o.k)",
    "o.v + 1 in (select u.v from u where u.k = o.k)",
  )

  private val probes: Vector[String] = subqueries.flatMap { in =>
    Vector(
      s"select id, $in as r from o order by id",
      s"select id from o where $in or id = 3 order by id",
    )
  } ++ Vector(
    "select id, case when o.v in (select u.v from u where u.k = o.k) then 1 when o.v not in (select u.k from u where u.k = o.w) then 2 else 3 end as r from o order by id",
    "select id, o.v in (select u.v from u where u.k = o.k) or o.k in (select u.k from u where u.v = o.v) as r from o order by id",
    "select id as a, v as a from o order by id",
    "select id as a, v as a, k as a2 from o order by id",
    "select id as a, id as a from o order by id",
    "select a from (select id as a, v as a from o) s order by 1",
    "select * from (select id as a, v as a from o) s order by 1",
    "with s as (select id as a, v as a from o) select a from s order by 1",
    "select k as a, count(*) as a from o group by k order by 1 nulls last, 2",
    "select k as a, avg(v) as a, sum(v) as a from o group by k order by 1 nulls last",
    "select id as a, v as a from o union all select k, v from u order by 1 nulls last, 2 nulls last",
    "select avg(v), avg(k), stddev(v), stddev(k) from o",
    "select stddev(k) as x, stddev(v) as y, variance(v) as x from o",
    "select count(distinct cast(v as varchar) || 'x') as c, count(distinct k) as d from o",
  )

  "a linked IN and repeated names" should "agree with DuckDB" in {
    probes.foreach(sql => withClue(sql)(duckPaths(sql, tables)))
  }

  "a linked IN of an int and a decimal" should "be refused" in {
    val sql = "select id, o.v in (select u.v * 0.5 from u where u.k = o.k) as r from o"
    val error = the[IllegalArgumentException] thrownBy Sql.run(sql, tables)
    error.getMessage should include("in a linked subquery is not supported")
  }
