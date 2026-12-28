package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * 699: outer/semi/anti joins, window functions, and ORDER BY ... LIMIT against DuckDB, on both the
 * columnar and row paths. Tables carry NULL keys, duplicate keys, and empty sides.
 */
class TestJoinWindowDifferential_699
    extends AnyFlatSpec
    with Matchers
    with SqlBatch
    with SqlQueryCheck:

  private val a: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableLongs(
          "k",
          Array(1L, 2L, 0L, 3L, 1L),
          Array(true, true, false, true, true),
        ),
        WideInput.nullableLongs("v", Array(10L, 20L, 30L, 40L, 50L), Array.fill(5)(true)),
        WideInput.nullableStrings(
          "s",
          Array("x", "y", "z", "x", "w"),
          Array(true, true, true, false, true),
        ),
      ),
      2,
    )

  private val b: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableLongs(
          "k",
          Array(1L, 1L, 0L, 4L),
          Array(true, true, false, true),
        ),
        WideInput.nullableLongs("p", Array(100L, 200L, 300L, 400L), Array.fill(4)(true)),
      ),
      2,
    )

  private val w: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "g",
          Array(1, 1, 1, 0, 2, 2),
          Array(true, true, true, false, true, true),
        ),
        WideInput.nullableInts(
          "k",
          Array(1, 2, 2, 3, 1, 0),
          Array(true, true, true, true, true, false),
        ),
        WideInput.nullableInts(
          "v",
          Array(10, 20, 20, 30, 40, 50),
          Array(true, true, false, true, true, true),
        ),
        WideInput.decimals("d", 10, 2, Array(105L, 205L, 205L, 305L, 405L, 505L)),
      ),
      2,
    )

  private val empty: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableLongs("k", Array.emptyLongArray, Array.emptyBooleanArray),
        WideInput.nullableLongs("v", Array.emptyLongArray, Array.emptyBooleanArray),
      ),
      1,
    )

  private val ab: Map[String, Dataset[Row]] = Map("a" -> a, "b" -> b)
  private val wt: Map[String, Dataset[Row]] = Map("w" -> w)

  "inner join" should "agree with duplicate and NULL keys" in {
    agree("SELECT a.k, a.v, b.p FROM a JOIN b ON a.k = b.k", ab)
  }

  "left join" should "agree, keeping unmatched probes with NULL payload" in {
    agree("SELECT a.k, a.v, b.p FROM a LEFT JOIN b ON a.k = b.k", ab)
  }

  // Finding (699): RIGHT JOIN is refused by the planner ("JOIN is not supported"); DuckDB
  // answers it. Recorded here as a support gap, not a wrong result.
  "right join" should "agree, keeping unmatched builds with NULL payload" ignore {
    agree("SELECT a.k, a.v, b.p FROM a RIGHT JOIN b ON a.k = b.k", ab)
  }

  // Finding (699): FULL OUTER JOIN is refused by the planner ("JOIN is not supported");
  // DuckDB answers it. Recorded here as a support gap, not a wrong result.
  "full outer join" should "agree on both sides' unmatched rows" ignore {
    agree("SELECT a.k, a.v, b.p FROM a FULL OUTER JOIN b ON a.k = b.k", ab)
  }

  "semi join" should "agree via EXISTS and never match NULL keys" in {
    agree("SELECT a.k, a.v FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k)", ab)
  }

  "anti join" should "agree via NOT EXISTS and keep NULL outer keys" in {
    agree("SELECT a.k, a.v FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = a.k)", ab)
  }

  // Finding (699): a non-equi join condition is refused by the planner ("JOIN is not
  // supported"); DuckDB answers it. Recorded here as a support gap, not a wrong result.
  "non-equi join" should "agree with a range condition and extra predicates" ignore {
    agree("SELECT a.k, a.v, b.p FROM a JOIN b ON a.k < b.k AND b.p > 150", ab)
  }

  "joins with empty sides" should "agree for inner and left (right is a support gap)" in {
    agree("SELECT a.k, e.v FROM a JOIN empty e ON a.k = e.k", Map("a" -> a, "empty" -> empty))
    agree("SELECT a.k, e.v FROM a LEFT JOIN empty e ON a.k = e.k", Map("a" -> a, "empty" -> empty))
  }

  "row_number" should "agree with ties and NULL partition/order keys" in {
    agreeOrdered(
      "SELECT g, k, v, row_number() OVER (PARTITION BY g ORDER BY k, v) AS rn FROM w ORDER BY g, k, v, rn",
      wt,
    )
  }

  "rank and dense_rank" should "agree on ties" in {
    agreeOrdered(
      "SELECT g, k, rank() OVER (ORDER BY k) AS r, dense_rank() OVER (ORDER BY k) AS d FROM w ORDER BY k, g",
      wt,
    )
  }

  "lag and lead" should "agree over partitions" in {
    agreeOrdered(
      "SELECT g, k, lag(v) OVER (PARTITION BY g ORDER BY k) AS prev, lead(v) OVER (PARTITION BY g ORDER BY k) AS next FROM w ORDER BY g, k",
      wt,
    )
  }

  "first_value and last_value" should "agree with default frames" in {
    agreeOrdered(
      "SELECT g, k, first_value(v) OVER (PARTITION BY g ORDER BY k) AS f, last_value(v) OVER (PARTITION BY g ORDER BY k) AS l FROM w ORDER BY g, k",
      wt,
    )
  }

  "window aggregates" should "agree over partitions and explicit frames" in {
    agreeOrdered(
      "SELECT g, k, sum(v) OVER (PARTITION BY g) AS total, count(v) OVER (PARTITION BY g) AS n, avg(v) OVER (PARTITION BY g) AS av FROM w ORDER BY g, k",
      wt,
    )
    agreeOrdered(
      "SELECT k, sum(v) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rolling FROM w ORDER BY k",
      wt,
    )
  }

  "ORDER BY" should "agree with several keys, mixed directions, and NULLs" in {
    agreeOrdered("SELECT g, k, v FROM w ORDER BY g DESC, k ASC, v DESC", wt)
    agreeOrdered("SELECT g, k, v FROM w ORDER BY v DESC, g ASC", wt)
  }

  "ORDER BY ... LIMIT" should "agree including ties at the cutoff" in {
    agreeOrdered("SELECT g, k, v FROM w ORDER BY v DESC LIMIT 3", wt)
    // Ties on k alone leave the row order engine-defined, so the second key pins the cutoff.
    agreeOrdered("SELECT g, k FROM w ORDER BY k, g LIMIT 2 OFFSET 1", wt)
  }

  "top-N on strings and decimals" should "agree" in {
    agreeOrdered("SELECT s, k FROM a ORDER BY s DESC, k LIMIT 2", Map("a" -> a))
    agreeOrdered("SELECT g, d FROM w ORDER BY d DESC LIMIT 3", wt)
  }

  private def agree(sql: String, input: Map[String, Dataset[Row]]): Unit =
    val duck = DuckConformance.query(sql, input)
    List(true, false).foreach { columnar =>
      withClue(s"columnar=$columnar sql=$sql") {
        canon(scarlet(sql, input, columnar)).map(_.mkString("|")).sorted shouldBe
          canon(duck).map(_.mkString("|")).sorted
      }
    }

  private def agreeOrdered(sql: String, input: Map[String, Dataset[Row]]): Unit =
    val duck = DuckConformance.query(sql, input)
    List(true, false).foreach { columnar =>
      withClue(s"columnar=$columnar sql=$sql") {
        canon(scarlet(sql, input, columnar)) shouldBe canon(duck)
      }
    }

  private def scarlet(
      sql: String,
      input: Map[String, Dataset[Row]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = columnar, optimize = true))
    Sql.run(sql, input) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case QueryResult.Value(Some(value), _) =>
        List(Vector(Cell.Int64(value)))
      case QueryResult.Value(None, _) => List(Vector(Cell.Null))
      case other => fail(s"expected rows, got $other")

  private def canon(rows: List[Vector[Cell]]): List[Vector[String]] =
    rows.map(_.map {
      case Cell.Null => "null"
      case Cell.Bool(value) => s"bool:$value"
      case Cell.Utf8(value) => s"utf8:$value"
      case Cell.Int32(value) => s"num:${java.math.BigDecimal.valueOf(value.toLong)}"
      case Cell.Int64(value) => s"num:${java.math.BigDecimal.valueOf(value)}"
      case Cell.Float64(value) => s"num:${java.math.BigDecimal.valueOf(value)}"
      case Cell.Float32(value) => s"num:${java.math.BigDecimal.valueOf(value.toDouble)}"
      case Cell.Decimal(_, scale, unscaled) =>
        s"num:${java.math.BigDecimal.valueOf(unscaled, scale)}"
      case Cell.Date(value) => s"date:$value"
      case Cell.Timestamp(value) => s"ts:$value"
      case Cell.Time(value) => s"time:$value"
      case other => s"other:$other"
    })
