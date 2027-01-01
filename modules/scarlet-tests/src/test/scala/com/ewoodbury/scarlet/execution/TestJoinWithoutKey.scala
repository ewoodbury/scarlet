package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/** Joins with no equality of two columns: a comma list, `CROSS JOIN` and `ON` a comparison. */
class TestJoinWithoutKey extends AnyFlatSpec with SqlQueryCheck:

  private def table(rows: Int, prefix: String): Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints(s"${prefix}id", Array.tabulate(rows)(identity)),
      WideInput.nullableInts(
        "k",
        Array.tabulate(rows)(_ * 3 % 11),
        Array.tabulate(rows)(_ % 7 != 3),
      ),
      WideInput.strings("s", Array.tabulate(rows)(i => s"t${i % 4}")),
    ),
    2,
  )

  private val tables =
    Map("a" -> table(23, "a"), "b" -> table(12, "b"), "c" -> table(5, "c"), "e" -> table(0, "e"))

  private def agree(queries: String*): Unit =
    queries.foreach(sql => withClue(sql)(duckPaths(sql, tables)))

  "a list of tables with nothing equal" should "pair every row" in {
    agree(
      "select aid, bid, a.k ak, b.k bk, b.s from a, b order by aid, bid",
      "select aid, bid from a cross join b order by aid, bid",
      "select * from b, c order by bid, cid",
      "select count(*) n, sum(a.k) x, sum(b.k) y from a, b",
      "select aid, bid from a, b where a.k > 4 and b.s = 't1' order by aid, bid",
      "select aid, bid from a, b where a.k < b.k order by aid, bid",
      "select aid, bid from a, b where a.k <> b.k or b.k is null order by aid, bid",
      "select aid, eid from a, e",
      "select eid, aid from e, a",
      "select x.bid, y.bid z from b x, b y where x.k + y.k = 9 order by x.bid, y.bid",
    )
  }

  "three tables" should "join on what is equal and pair the rest" in {
    agree(
      "select aid, bid, cid from a, b, c where a.k = b.k order by aid, bid, cid",
      "select aid, bid, cid from a, b, c where b.k = c.k and a.k > 5 order by aid, bid, cid",
      "select aid, bid, cid from a cross join b join c on b.k = c.k order by aid, bid, cid",
      "select aid, bid, cid from a, b cross join c where a.k = c.k and b.bid < 3 order by aid, bid, cid",
      "select aid, bid, cid from a cross join c left join b on a.k = b.k order by aid, bid, cid",
    )
  }

  "ON a comparison" should "keep the pairs that pass" in {
    agree(
      "select aid, bid from a join b on a.k < b.k order by aid, bid",
      "select aid, bid from a join b on a.k between b.k - 1 and b.k + 1 order by aid, bid",
      "select aid, bid from a join b on a.k > b.k and b.s = 't2' and a.s <> b.s order by aid, bid",
      "select aid, bid from a join b on a.k = b.k + 1 order by aid, bid",
      "select aid, bid from a join b on a.k = b.k or a.s = b.s order by aid, bid",
      "select aid, bid from a join b on a.k > 6 where b.k < 4 order by aid, bid",
      "select aid, bid, cid from a join b on a.k < b.k join c on c.k = a.k order by aid, bid, cid",
      "select aid, bid, cid from a join b on a.k < b.k right join c on c.k = a.k order by aid, bid, cid",
      "select a.s, count(*) n from a join b on a.k >= b.k group by a.s order by a.s",
    )
  }

  "an outer join ON a comparison" should "be refused by name" in {
    refused("select aid, bid from a left join b on a.k < b.k", "JOIN is not supported", tables)
    refused("select aid, bid from a full join b on a.k < b.k", "JOIN is not supported", tables)
  }
