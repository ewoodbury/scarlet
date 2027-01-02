package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

/**
 * Filters move below other filters, to the other side of a join, and into a `WITH` table that is
 * read more than once. No answer changes.
 */
class TestFilterPlaces extends AnyFlatSpec with SpillCheck:

  private lazy val input = Map("t" -> rowsOf(2000, 0), "u" -> rowsOf(900, 100))

  private def check(sql: String): Unit =
    val wanted = DuckConformance.query(sql, input).toVector
    withClue(s"$sql: ")(sameBag(inMemory(sql, input), wanted))
    withClue(s"$sql with files: ")(sameBag(spilled(sql, input, Tiny, 4)._1, wanted))

  "a filter on a join key" should "give the same rows on either side" in {
    Vector("join", "left join", "right join", "full join").foreach { kind =>
      check(s"select t.id, u.id from t $kind u on t.k = u.k and t.hot = u.hot where t.k = 42")
      check(s"select t.id, u.id from t $kind u on t.k = u.k and t.hot = u.hot where u.hot = 40")
      check(s"select t.id, u.id from t $kind u on t.w = u.w where t.w = 'wört 150'")
      check(s"select t.id, u.id from t $kind u on t.id = u.id where t.id > 500 and u.k < 500")
      check(s"select t.id, u.id from t $kind u on t.k = u.k where t.k is null and t.id < 50")
    }
  }

  it should "pass the other filters above grouped rows" in {
    val grouped = (from: String) => s"(select k, hot, count(*) c, sum(v) s from $from group by k, hot)"
    check(s"select a.k, a.c from ${grouped("t")} a where a.c > 1 and a.s > 100 and a.k = 42")
    check(
      s"select a.k, a.c, b.c from ${grouped("t")} a left join ${grouped("u")} b " +
        "on a.k = b.k and a.hot = b.hot where coalesce(b.c, 0) + a.c > 1 and a.hot = 7 and a.k < 9",
    )
  }

  "a WITH table read more than once" should "agree with DuckDB" in {
    val years = "with y as (select hot h, k, count(*) c, sum(v) s from t group by hot, k) "
    Vector(
      "select a.k, a.c, b.c from y a, y b where a.k = b.k and a.h = 7 and b.h = 40 - 30",
      "select a.k, a.c, b.c from y a left join y b on a.k = b.k and b.h = 20 where a.h = 7",
      "select a.k, a.c, b.c from y a left join y b on a.k = b.k where a.h = 7 and b.h in (20, 30)",
      "select a.k, a.c, b.c from y a full join y b on a.k = b.k where a.h = 7 and b.h = 7",
      "select k, c from y where h = 7 and c > 1 union all select k, s from y where h in (10, 20)",
      "select a.k from y a where a.h = 7 and a.c < (select max(c) from y)",
      "select count(*) c, 1 one from y a, y b where a.h = 7 and b.h = 10",
      "select sum(a.c) over (partition by a.k) s, a.k from y a join y b using (k) where a.h = 7",
      "select a.k from y a where a.h = 7 and a.k in (select k from y where h = 20)",
      "select a.k, b.k from y a, y b where a.h = 7 and b.h = 7 and a.k = b.k and a.k is not null",
    ).foreach(sql => check(years + sql))
    check(
      "with a as (select k, hot h from t), b as (select * from a where h = 7) " +
        "select count(*) c, 1 one from a, b where a.h = 10 and a.k = b.k group by a.h",
    )
  }
