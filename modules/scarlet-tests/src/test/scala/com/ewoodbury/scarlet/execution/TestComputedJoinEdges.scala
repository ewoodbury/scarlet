package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/** Joins on computed values where a row that a filter drops must not be computed, and others. */
class TestComputedJoinEdges extends AnyFlatSpec with Matchers with SqlQueryCheck:

  private def texts(name: String, values: Array[String]) =
    WideInput.strings(name, values)

  private val tables: Map[String, Dataset[Row]] = Map(
    "a" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.tabulate(30)(identity)),
        WideInput.nullableInts("k", Array.tabulate(30)(_ % 5), Array.tabulate(30)(_ % 7 != 3)),
        WideInput.nullableInts("v", Array.tabulate(30)(_ % 6), Array.tabulate(30)(_ % 8 != 5)),
        texts("kind", Array.tabulate(30)(row => if row % 3 == 0 then "x" else "n")),
        texts("txt", Array.tabulate(30)(row => if row % 3 == 0 then "bad" else s"${row % 6}")),
        WideInput.ints("big", Array.tabulate(30)(r => if r % 10 == 9 then Int.MaxValue else r)),
      ),
      3,
    ),
    "b" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("bid", Array.tabulate(12)(identity)),
        WideInput.nullableInts("k", Array.tabulate(12)(_ % 4), Array.tabulate(12)(_ % 5 != 4)),
        WideInput.nullableInts("v", Array.tabulate(12)(_ % 5), Array.tabulate(12)(_ % 6 != 2)),
        WideInput.longs("w", Array.tabulate(12)(row => (row % 5).toLong)),
        texts("t", Array.tabulate(12)(row => s"${row % 5}")),
      ),
      2,
    ),
    "c" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("cid", Array.tabulate(6)(identity)),
        WideInput.nullableInts("k", Array.tabulate(6)(identity), Array.tabulate(6)(_ != 4)),
      ),
      1,
    ),
  )

  private val conditions = Vector(
    "a.v = b.v + 1",
    "a.v + 1 = b.v",
    "a.k = b.k and a.v = b.v + 1",
    "a.k = b.k and a.v - 1 = b.w",
    "a.v + 1 = b.v + 2 and a.k = b.k",
    "a.k = b.w and a.v = b.v + 1",
    "a.k = b.k and cast(a.v as varchar) = b.t",
    "coalesce(a.v, 0) = coalesce(b.v, 0) and a.k = b.k",
    "a.k = b.k and b.v + 1 = a.v and a.v * 2 = b.w * 2",
    "a.v * 0.5 = b.v * 0.5 and a.k = b.k",
  )

  private val joins = conditions.flatMap { on =>
    Vector("join", "left join", "right join", "full join").map { kind =>
      s"select a.id, a.k as ak, b.bid, b.k as bk from a $kind b on $on " +
        "order by 1 nulls last, 3 nulls last"
    } ++ Vector(
      s"select a.id, a.k as ak, b.k as bk, b.bid from a, b where $on order by 1, 4",
      s"select a.id from a where exists (select 1 from b where $on) order by 1",
      s"select a.id from a where not exists (select 1 from b where $on) order by 1",
      s"select a.id, exists (select 1 from b where $on) as e from a order by 1",
      s"select count(*) as n, sum(a.id) as s, max(c.cid) as m from a join b on $on join c on c.k = b.k + 1",
    )
  }

  private val guarded = Vector(
    "select a.id, b.bid from a join b on a.k = b.k where a.kind = 'n' and cast(a.txt as integer) = b.v + 1 order by 1, 2",
    "select a.id, b.bid from a, b where a.kind = 'n' and cast(a.txt as integer) = b.v order by 1, 2",
    "select a.id, b.bid from a join b on a.k = b.k and a.kind = 'n' and cast(a.txt as integer) = b.v order by 1, 2",
    "select a.id, b.bid from (select * from a where kind = 'n') a join b on a.k = b.k and cast(a.txt as integer) = b.v order by 1, 2",
    "select a.id, b.bid from a join b on a.k = b.k where a.big < 1000 and a.big + 1 = b.bid order by 1, 2",
    "select a.id, b.bid from b left join a on a.k = b.k and a.kind = 'n' and cast(a.txt as integer) = b.v order by 1, 2",
    "select a.id, b.bid from b left join a on a.kind = 'n' and cast(a.txt as integer) = b.v + 1 order by 1, 2",
    "select a.id from a where a.big < 1000 and exists (select 1 from b where b.k = a.k and b.bid = a.big + 1) order by 1",
  )

  /** An inner join keeps these as filters. */
  private val innerOnly = Vector(
    "a.k = b.k and a.v + b.v = 4",
    "a.v * 0.5 = b.v and a.k = b.k",
    "cast(a.v as double) = cast(b.v as double) and a.k = b.k",
  ).flatMap { on =>
    Vector(
      s"select a.id, b.bid from a join b on $on order by 1, 2",
      s"select a.id, b.bid from a, b where $on order by 1, 2",
    )
  }

  private val paged = Vector(
    "select id, k from a order by k nulls last, id limit 4 offset 27",
    "select k, count(*) as n from a group by k order by n desc, k nulls last limit 2 offset 1",
    "select k, v, count(*) as n from a group by k, v order by n desc, k nulls last, v nulls last limit 3 offset 5",
    "select k, v, sum(id) as n from a group by k, v order by n desc, k nulls last, v nulls last limit 0 offset 2",
    "select k, v, sum(id) as n from a group by k, v order by n, k nulls last, v nulls last limit 5 offset 1000",
  )

  "joins on computed values, and pages of sorted groups" should "agree with DuckDB" in {
    val failed = (joins ++ guarded ++ innerOnly ++ paged).flatMap { sql =>
      scala.util
        .Try(duckPaths(sql, tables))
        .failed
        .toOption
        .map(e => s"$sql\n    ${e.toString.take(260)}")
    }
    withClue(failed.mkString("\n", "\n", "\n"))(failed shouldBe empty)
  }

  /** Few kinds, many names: a join on the kind alone gives a thousand rows for each row. */
  private val sales: Map[String, Dataset[Row]] =
    val rows = 6000
    Map(
      "v" -> DatasetPlans.ofColumns(
        Vector(
          texts("kind", Array.tabulate(rows)(row => s"kind${row / 12 % 2}")),
          texts("name", Array.tabulate(rows)(row => s"name${row / 12}")),
          WideInput.nullableStrings(
            "shop",
            Array.tabulate(rows)(row => s"shop${row / 12 % 7}"),
            Array.tabulate(rows)(row => row / 12 % 50 != 9),
          ),
          WideInput.longs("m", Array.tabulate(rows)(row => (row % 12).toLong)),
          WideInput.ints("s", Array.tabulate(rows)(row => row * 31 % 997)),
        ),
        3,
      ),
    )

  private val same = Vector("a.kind = X.kind", "a.name = X.name", "a.shop = X.shop")

  "three copies of a table that agree in several columns" should "be joined as in DuckDB" in {
    def on(copy: String) = same.map(_.replace("X", copy)).mkString(" and ")
    val ranked = "with r as (select kind, name, shop, m, s, " +
      "rank() over (partition by kind, name, shop order by m) as n from v)"
    val picked = "select a.name, a.m, a.s, b.s as before, c.s as after"
    Vector(
      s"$picked from v a, v b, v c where ${on("b")} and ${on("c")} and a.m = b.m + 1 and a.m = c.m - 1 order by 1, 2",
      s"$picked from v a, v b, v c where ${on("b")} and ${on("c")} and a.m = b.m and b.m = c.m order by 1, 2",
      s"$picked from v a join v b on ${on("b")} and a.m = b.m + 1 join v c on ${on("c")} and a.m = c.m - 1 order by 1, 2",
      s"$picked from v a join v b on a.kind = b.kind join v c on a.kind = c.kind where ${on("b")} and ${on("c")} and a.m = b.m and a.m = c.m order by 1, 2",
      s"$ranked $picked from r a, r b, r c where ${on("b")} and ${on("c")} and a.n = b.n + 1 and a.n = c.n - 1 order by 1, 2",
    ).foreach(sql => withClue(sql)(duckPaths(sql, sales)))
  }
