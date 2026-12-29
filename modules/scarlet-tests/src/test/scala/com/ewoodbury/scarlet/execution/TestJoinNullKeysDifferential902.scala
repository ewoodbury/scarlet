package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Joins on nullable keys against the DuckDB oracle through [[SqlQueryCheck.duckPaths]]: inner and
 * left joins, plus semi joins via `IN` and anti joins via `NOT IN` / `NOT EXISTS`, over int, long,
 * text, and composite keys. Right and full outer joins are refused by the planner (finding
 * recorded by 699), so they stay `pending` here rather than being dropped.
 */
final class TestJoinNullKeysDifferential902 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val ints: Map[String, Dataset[Row]] =
    Map(
      "a" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("k", Array(1, 2, 0, 3, 1), Array(true, true, false, true, true)),
          WideInput.nullableInts("v", Array(10, 20, 30, 40, 50), Array.fill(5)(true)),
        ),
        2,
      ),
      "b" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("k", Array(1, 1, 0, 4), Array(true, true, false, true)),
          WideInput.nullableInts("p", Array(100, 200, 300, 400), Array.fill(4)(true)),
        ),
        2,
      ),
    )

  private val longs: Map[String, Dataset[Row]] =
    Map(
      "a" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableLongs(
            "k",
            Array(10000000000L, 2L, 0L, 3L),
            Array(true, true, false, true),
          ),
          WideInput.nullableLongs("v", Array(10L, 20L, 30L, 40L), Array.fill(4)(true)),
        ),
        2,
      ),
      "b" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableLongs(
            "k",
            Array(10000000000L, 1L, 0L),
            Array(true, true, false),
          ),
          WideInput.nullableLongs("p", Array(100L, 200L, 300L), Array.fill(3)(true)),
        ),
        2,
      ),
    )

  private val texts: Map[String, Dataset[Row]] =
    Map(
      "a" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableStrings(
            "s",
            Array("x", "y", "z", "x"),
            Array(true, true, true, false),
          ),
          WideInput.nullableInts("v", Array(10, 20, 30, 40), Array.fill(4)(true)),
        ),
        2,
      ),
      "b" -> DatasetPlans.ofColumns(
        Vector(
          WideInput
            .nullableStrings("s", Array("x", "x", "z", "w"), Array(true, true, false, true)),
          WideInput.nullableInts("p", Array(100, 200, 300, 400), Array.fill(4)(true)),
        ),
        2,
      ),
    )

  private val composites: Map[String, Dataset[Row]] =
    Map(
      "a" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("k", Array(1, 1, 2, 0), Array(true, true, true, false)),
          WideInput.nullableStrings(
            "s",
            Array("x", "y", "x", "x"),
            Array(true, true, true, true),
          ),
          WideInput.nullableInts("v", Array(10, 20, 30, 40), Array.fill(4)(true)),
        ),
        2,
      ),
      "b" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("k", Array(1, 1, 2, 1), Array(true, true, true, false)),
          WideInput.nullableStrings("s", Array("x", "y", "y", "x"), Array(true, true, true, true)),
          WideInput.nullableInts("p", Array(100, 200, 300, 400), Array.fill(4)(true)),
        ),
        2,
      ),
    )

  private def agree(sql: String, input: Map[String, Dataset[Row]]): Unit =
    val (scarlet, _) = duckPaths(sql, input)
    val _ = scarlet

  "inner join" should "agree on int keys, with duplicate and NULL keys" in {
    agree(
      "select a.k, a.v, b.p from a join b on a.k = b.k order by a.k, a.v, b.p",
      ints,
    )
  }

  it should "agree on long keys, with duplicate and NULL keys" in {
    agree(
      "select a.k, a.v, b.p from a join b on a.k = b.k order by a.k, a.v, b.p",
      longs,
    )
  }

  it should "agree on text keys, with duplicate and NULL keys" in {
    // Finding (902): Utf8 join keys are refused ("a join key must be an int, a long, ...,
    // found Utf8 and Utf8"); DuckDB answers. Support gap, not a wrong result.
    pending
    agree(
      "select a.s, a.v, b.p from a join b on a.s = b.s order by a.s, a.v, b.p",
      texts,
    )
  }

  it should "agree on composite keys, with a NULL in either part" in {
    // Finding (902): multi-key joins are refused ("JOIN is not supported"); DuckDB answers.
    // Support gap, not a wrong result.
    pending
    agree(
      "select a.k, a.s, a.v, b.p from a join b on a.k = b.k and a.s = b.s " +
        "order by a.k, a.s, a.v, b.p",
      composites,
    )
  }

  "left join" should "agree on int keys, keeping unmatched probes" in {
    agree(
      "select a.k, a.v, b.p from a left join b on a.k = b.k order by a.k, a.v, b.p",
      ints,
    )
  }

  it should "agree on text keys, keeping unmatched probes" in {
    // Finding (902): same Utf8 join-key refusal as the inner join above.
    pending
    agree(
      "select a.s, a.v, b.p from a left join b on a.s = b.s order by a.s, a.v, b.p",
      texts,
    )
  }

  it should "agree on composite keys, with a NULL in either part" in {
    // Finding (902): same multi-key refusal as the inner join above.
    pending
    agree(
      "select a.k, a.s, a.v, b.p from a left join b on a.k = b.k and a.s = b.s " +
        "order by a.k, a.s, a.v, b.p",
      composites,
    )
  }

  "semi join" should "agree via IN on int keys" in {
    agree("select a.k, a.v from a where a.k in (select k from b) order by a.k, a.v", ints)
  }

  it should "agree via IN on text keys" in {
    // Finding (902): the subquery membership is a join key, so the Utf8 refusal above applies.
    pending
    agree("select a.s, a.v from a where a.s in (select s from b) order by a.s, a.v", texts)
  }

  "anti join" should "agree via NOT IN on int keys" in {
    agree("select a.k, a.v from a where a.k not in (select k from b) order by a.k, a.v", ints)
  }

  it should "agree via NOT IN on text keys" in {
    // Finding (902): same Utf8 join-key refusal as the semi join above.
    pending
    agree("select a.s, a.v from a where a.s not in (select s from b) order by a.s, a.v", texts)
  }

  it should "agree via NOT EXISTS on int keys" in {
    agree(
      "select a.k, a.v from a where not exists (select 1 from b where b.k = a.k) " +
        "order by a.k, a.v",
      ints,
    )
  }

  it should "agree via NOT EXISTS on text keys" in {
    // Finding (902): same Utf8 join-key refusal as the semi join above.
    pending
    agree(
      "select a.s, a.v from a where not exists (select 1 from b where b.s = a.s) " +
        "order by a.s, a.v",
      texts,
    )
  }

  "right and full outer joins" should "agree on nullable keys" in {
    pending
    agree(
      "select a.k, a.v, b.p from a right join b on a.k = b.k order by a.k, a.v, b.p",
      ints,
    )
    agree(
      "select a.k, a.v, b.p from a full outer join b on a.k = b.k order by a.k, a.v, b.p",
      ints,
    )
  }
