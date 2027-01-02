package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*

/**
 * With spilling on, a union gives its rows to a join or a group one arm after the other, and a join
 * of two sides in memory sends the left rows through a table of the right ones. Both have to give
 * the rows of the plain path, which builds each result whole.
 */
class TestStreamedUnions extends AnyFlatSpec with SpillCheck:

  private lazy val input = tables(20000)

  private def check(sql: String, input: => Map[String, Dataset[Row]] = input): Unit =
    val wanted = inMemory(sql, input)
    for
      budget <- Vector(Tiny, Usual)
      threads <- Vector(1, 4)
    do
      withClue(s"$sql with $budget bytes and $threads threads: ") {
        sameBag(spilled(sql, input, budget, threads)._1, wanted)
      }

  private val same = "(select id, k, hot, w, d from t union all select id, hot, k, w, d from u)"

  "a group over a union" should "read each arm in turn" in {
    check(s"select k, count(*) as c, sum(hot) as s, max(w) as m from $same x group by k")
    check(s"select w, count(d) as c, min(id) as i from $same x where id % 3 = 1 group by w")
    check(
      "select hot, count(*) as c from (select hot from t union all select hot from u " +
        "union all select k from t where id < 500) x group by hot",
    )
  }

  it should "take an arm that is a join, a group or empty" in {
    check(
      "select k, sum(n) as s from (select t.k, u.v as n from t join u on t.id = u.id " +
        "union all select k, count(*) as n from u group by k " +
        "union all select k, v from t where id < 0) x group by k",
    )
    val none = Map("t" -> rowsOf(0, 0), "u" -> rowsOf(0, 1))
    check(s"select k, count(*) as c from $same x group by k", none)
  }

  "a join over a union" should "match the rows of every arm" in {
    check(
      s"select u.k, count(*) as c, sum(x.hot) as s from $same x join u on x.id = u.id " +
        "where u.v < 9000 group by u.k",
    )
    check(s"select x.id, u.w from $same x left join u on x.k = u.id and x.w = u.w")
    check(s"select count(*) as c, sum(x.id) as s from $same x join u on x.w = u.w")
    check(s"select x.id, u.id as other from u join $same x on x.k = u.id")
  }

  "a join of two groups" should "keep the left rows that match nothing" in {
    val left = "(select w, count(*) as n from t group by w)"
    val right = "(select w, sum(v) as s from u where id % 7 = 0 group by w)"
    check(s"select a.w, a.n, b.s from $left a left join $right b on a.w = b.w")
    check(s"select a.w, a.n, b.s from $left a join $right b on a.w = b.w")
    check(
      s"select count(*) as c, sum(a.n) as n, sum(b.s) as s from $left a " +
        s"left join $right b on a.w = b.w left join u on u.id = b.s where b.s is null",
    )
  }

  it should "join rows of one very common key in ranges" in {
    check(
      "select a.h, count(*) as c, sum(b.n) as s from (select hot as h, r, " +
        "count(*) as n from (select hot, id % 200 as r from t) y group by hot, r) a join (select hot as h, r, " +
        "count(*) as n from (select hot, id % 100 as r from u) z group by hot, r) b on a.h = b.h group by a.h",
    )
  }

  it should "leave nothing behind when it is cancelled" in {
    leavesNothing(
      s"select w, count(*) as c, sum(hot) as s from $same x group by w, id",
      input,
    )
  }
