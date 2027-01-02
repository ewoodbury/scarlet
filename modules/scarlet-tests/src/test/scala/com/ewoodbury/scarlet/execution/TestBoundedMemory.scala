package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.core.internal.*

/**
 * What a query writes to files follows the size of its result, not that of its input: a group by
 * with few groups writes few rows, and a sort with a limit keeps only rows that can be among the
 * first.
 */
class TestBoundedMemory extends AnyFlatSpec with SpillCheck:

  private val rows = 300000
  private lazy val input = tables(rows)

  /** The bytes that `sql` wrote, after its rows are checked. */
  private def wrote(sql: String, budget: Long): Long =
    val wanted = inMemory(sql, input)
    EngineConfig.set(spilling(budget))
    val measured = dataset(sql, input).collectMeasured()
    sameBag(measured.result.toVector.map(_.cells), wanted)
    measured.metrics.spillByteCount

  "a group by with few groups" should "write few rows, whatever it reads" in {
    Vector(
      "select k, count(*) as n, sum(v) as s, min(w) as m from t group by k",
      "select day, count(*) as n, max(d) as m from t group by day",
      "select day, k % 5 as r, n from (select day, k, count(*) as n from t where id % 900 < 40 group by day, k) x",
    ).foreach { sql =>
      withClue(s"$sql: ")(wrote(sql, 256L << 10) should be < rows.toLong * 2L)
    }
  }

  "a group by with a group for each row" should "give every group once" in {
    wrote("select id, count(*) as n, sum(v) as s from t group by id", 1L << 20) should be > 0L
  }

  "a sort with a limit" should "give the same rows in the same order from little memory" in {
    Vector(
      "select * from t order by w desc, id limit 20 offset 5000",
      "select id, x from t order by x, v desc, id limit 300",
      "select id, hot from t order by hot limit 70",
      "select id, d from t where k > 3 order by d desc nulls last, id desc limit 4000",
    ).foreach { sql =>
      val wanted = inMemory(sql, input)
      withClue(s"$sql: ")(spilled(sql, input, 2L << 20)._1 shouldBe wanted)
    }
  }
