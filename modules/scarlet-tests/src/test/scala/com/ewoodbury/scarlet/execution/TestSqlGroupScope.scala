package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/** Expressions over the keys and aggregates of a group, checked against DuckDB. */
final class TestSqlGroupScope extends AnyFlatSpec with SqlQueryCheck:

  private def table(rows: Int, shift: Int): Dataset[Row] =
    def some(every: Int, at: Int): Array[Boolean] = Array.tabulate(rows)(_ % every != at)
    DatasetPlans.ofColumns(
      Vector(
        WideInput.longs("id", Array.tabulate(rows)(_.toLong)),
        WideInput.nullableInts("k", Array.tabulate(rows)(i => (i * 3 + shift) % 6), some(7, 2)),
        WideInput.decimals("d", 12, 2, Array.tabulate(rows)(i => (i * 5L + shift) % 90 * 50)),
        WideInput.nullableInts(
          "v",
          Array.tabulate(rows)(i => (i * 7 + shift) % 40 - 9),
          some(6, 2),
        ),
        WideInput.strings("u", Array.tabulate(rows)(i => s"c${(i + shift) % 4}")),
        WideInput.doubles("x", Array.tabulate(rows)(i => (i * 11 + shift) % 70 / 4.0)),
        WideInput.dates("dt", Array.tabulate(rows)(i => 19723 + (i * 17 + shift) % 400)),
      ),
      2,
    )

  private val input = Map("t" -> table(200, 1), "s" -> table(60, 13))

  private val expressions = List(
    """coalesce(sum(v), 0)""",
    """nullif(sum(v), 0)""",
    """cast(sum(v) as varchar)""",
    """cast(sum(d) as double)""",
    """round(avg(x), 2)""",
    """abs(sum(v))""",
    """greatest(sum(v), 0)""",
    """case when sum(v) > 50 then 'big' else 'small' end""",
    """case when count(*) > 30 then sum(v) else 0 end""",
    """min(u) || '-' || max(u)""",
    """sum(v) is null""",
    """sum(v) between 1 and 90""",
    """extract(year from max(dt))""",
    """sum(v) / 3""",
    """-sum(v)""",
    """sum(x) * 0.5""",
    """count(distinct v) + 1""",
    """sum(v * 2) + sum(id)""",
  )

  private val statements = List(
    """select k, sum(v) filter (where v > 3) as a, count(*) filter (where u = 'c1') as b from t group by k""",
    """select avg(x) filter (where v > 3) as a, count(distinct u) filter (where v > 3) as b from t""",
    """select k, u, sum(v) as s, sum(sum(v)) over (partition by k) as p from t group by k, u""",
    """select k, u, rank() over (partition by k order by sum(v) desc, u) as r from t group by k, u""",
    """select k, avg(sum(v)) over () - sum(v) as r from t group by k""",
    """select k, row_number() over (order by count(*), k) as r from t group by k having count(*) > 5""",
    """select k, sum(v) as s, sum(sum(v)) over w as p from t group by k window w as (order by k)""",
    """select k, u, sum(v) + 1 as s from t group by rollup(k, u)""",
    """select k, u, coalesce(sum(v), 0) as s, grouping(k) + grouping(u) as g from t group by rollup(k, u)""",
    """select k, u, coalesce(sum(v), 0) as s, grouping(k) + grouping(u) as g from t group by cube(k, u)""",
    """select coalesce(k, -5) as kk, count(*) as n from t group by grouping sets ((k), ())""",
    """select k, u, sum(v) as s, rank() over (partition by grouping(k) + grouping(u) order by sum(v) desc, k, u) as r from t group by rollup(k, u)""",
    """select case when grouping(k) = 1 then 'all' else 'one' end as l, sum(v) as s from t group by rollup(k)""",
    """select k, u from t group by k, u""",
    """select u from t group by k, u""",
    """select k from t group by k having count(*) > 28""",
    """select k from t group by k order by count(*) desc, k""",
    """select k, sum(v) as s from t group by k order by sum(v) + count(*) desc, k""",
    """select k, sum(v) as s from t group by k order by avg(x), k limit 4""",
    """select k as z, sum(v) + 1 as s from t group by k order by z desc nulls last""",
    """select k as z, sum(v) + 1 as s from t group by 1 order by 2, 1""",
    """select k, sum(v) as s from t group by k having sum(v) > count(*) and max(x) > 2""",
    """select k, sum(v) as s from t group by k having k in (1, 2) or sum(v) > 500""",
    """select k, sum(v) as s from t group by k having sum(v) > (select avg(v) from t)""",
    """select k, sum(v) as s from t group by k having sum(v) + 1 > (select avg(v) from t)""",
    """select k, coalesce(sum(v), 0) as s, (select max(v) from s) as m from t group by k""",
    """select k + 1 as a, k * 2 as b, max(u) || '!' as c from t group by k""",
    """select k + 1 as a, sum(v) as s from t group by k + 1""",
    """select (k + 1) * 2 as a, sum(v) as s from t group by k + 1""",
    """select upper(u) || 'z' as a, count(*) + 1 as n from t group by upper(u)""",
    """select substring(u, 1, 1) as a, round(avg(x), 2) as n from t group by substring(u, 1, 1)""",
    """select year(dt) + 1 as y, count(*) * 2 as n from t group by year(dt)""",
    """select case when v > 5 then 'a' else 'b' end as c, coalesce(sum(x), 0) as s from t group by case when v > 5 then 'a' else 'b' end""",
    """select t.k, s.k as sk, count(*) + 1 as n from t join s on t.id = s.id group by t.k, s.k""",
    """select s.k, coalesce(sum(t.v), 0) + s.k as n from t join s on t.id = s.id group by s.k order by s.k""",
    """select t.u, sum(t.v * 2) - sum(s.v) as n from t left join s on t.id = s.id group by t.u having sum(s.v) is not null""",
    """select sum(v) + sum(v) as s, count(*) as n from t having count(*) > 1000""",
    """select sum(v) as s from t having count(*) > 5""",
    """select 'x' as l, sum(v) as s, 1 + 2 as c from t""",
    """select max(v) - min(v) as r, sum(x) / count(x) as m from t where id < 0""",
    """select s + 1 as r from (select sum(v) as s from t) z""",
    """select k, u, rank() over (partition by k order by sum(v) desc, u) as r from t group by k, u""",
    """select k, rank() over (order by sum(v) filter (where v > 3) desc, k) as r from t group by k""",
  )

  private val guarded = List(
    """select id, case when v <> 0 then x / v end as r from t order by id""",
    """select id, case when v <> 0 then k / v end is null as r from t order by id""",
    """select id, case when v = 0 then 0 else d / v end is null as r from t order by id""",
    """select id, case when v <> 0 then 7 % v end as r from t order by id""",
    """select id, case when v <> 0 then case when k > 2 then x / v else x end end as r from t order by id""",
    """select id, case when v = 0 then null when x / v > 1 then 'a' else 'b' end as r from t order by id""",
    """select id from t where case when v > 0 then x / v else null end > 0.1 order by id""",
    """select k, case when sum(v) <> 0 then sum(x) / sum(v) end as r from t group by k order by k""",
    """select id, x / v as r from t where v <> 0 order by id""",
    """select id, x / 2 as r, case when v > 1 then x / 2 end as q from t order by id""",
  )

  "an expression over aggregates" should "match DuckDB with keys, without, and over no rows" in {
    expressions.foreach { expression =>
      agree(s"select k, $expression as r from t group by k order by k")
      agree(s"select $expression as r from t")
      agree(s"select $expression as r from t where id < 0")
      // A boolean cannot be a sort key yet.
      val boolean = expression.endsWith("is null") || expression.contains(" between ")
      if !boolean then agree(s"select k from t group by k order by $expression, k")
    }
  }

  "a grouped statement" should "match DuckDB" in {
    statements.foreach { statement =>
      val ordered = " order by ".r.findAllMatchIn(statement).exists { found =>
        val before = statement.take(found.start)
        before.count(_ == '(') == before.count(_ == ')')
      }
      // Rows without an ORDER BY have no order to compare, so they are sorted by every column.
      val width = DuckConformance.query(statement, input).headOption.fold(0)(_.size)
      if ordered || width == 0 then agree(statement)
      else agree(statement + (1 to width).mkString(" order by ", ", ", ""))
    }
  }

  "a division in a CASE" should "not fail for the rows its arm leaves out" in
    guarded.foreach(agree)

  "ROUND of a float" should "round the stored number, not its text" in {
    val _ = duckPaths(
      "select id, round(cast(id * 5 + 1 as double) * 0.005, 2) as r from t order by id",
      input,
    )
  }

  "a statement that is not valid SQL" should "be refused" in {
    List(
      """select k, v, sum(v) + 1 as s from t group by k""" ->
        "must be in the GROUP BY",
      """select sum(v), v from t""" ->
        "must be in the GROUP BY",
      """select k, u from t group by rollup(k)""" ->
        "must be in the GROUP BY",
      """select t.k, sum(v) + 1 as s from t join s on t.id = s.id group by t.k""" ->
        "on both sides of the join",
      """select k, sum(sum(v)) as s from t group by k""" ->
        "not supported",
      """select k, sum(v) as s from t group by k having rank() over (order by k) = 1""" ->
        "a window function is not supported",
      """select v from t where rank() over (order by v) = 1""" ->
        "a window function is not supported",
      """select sum(sum(v) over ()) as s from t""" ->
        "a window function is not supported",
      """select *, sum(v) + 1 as s from t group by k""" ->
        "a grouped select lists the keys",
    ).foreach((statement, reason) => refused(statement, reason, input))
  }

  private def agree(statement: String): Unit =
    val _ = withClue(statement)(duckPaths(statement, input))
