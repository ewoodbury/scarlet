package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, QueryOptions}

/** A group that a plan has more than once runs once, and the answers are DuckDB's. */
final class TestRepeatedParts extends AnyFlatSpec with DuckTables:

  protected val specs: Vector[(String, String, Vector[ColumnField])] = Vector(
    (
      "a",
      """SELECT CASE WHEN i % 31 = 0 THEN NULL ELSE CAST(i * 7 % 4000 AS BIGINT) END AS k,
        |  CAST(i % 9 AS INT) AS g, CAST(i % 101 AS INT) AS n, 'a' || (i % 500) AS t
        |FROM range(60000) r(i)""".stripMargin,
      Vector(
        ColumnField("k", ColumnKind.Int64),
        ColumnField("g", ColumnKind.Int32),
        ColumnField("n", ColumnKind.Int32),
        ColumnField("t", ColumnKind.Utf8),
      ),
    ),
    (
      "b",
      """SELECT CASE WHEN i % 29 = 0 THEN NULL ELSE CAST(i * 11 % 6000 + 1000 AS BIGINT) END AS k,
        |  CAST(i % 9 AS INT) AS g, CAST(i % 103 AS INT) AS n, 'a' || (i % 700) AS t
        |FROM range(50000) r(i)""".stripMargin,
      Vector(
        ColumnField("k", ColumnKind.Int64),
        ColumnField("g", ColumnKind.Int32),
        ColumnField("n", ColumnKind.Int32),
        ColumnField("t", ColumnKind.Utf8),
      ),
    ),
  )

  private def full(key: String): String =
    s"""SELECT x.$key, x.s, y.$key, y.s
       |FROM (SELECT $key, SUM(n) AS s FROM a GROUP BY $key) x
       |FULL OUTER JOIN (SELECT $key, SUM(n) AS s FROM b GROUP BY $key) y
       |ON x.$key = y.$key""".stripMargin

  private def shared(sql: String)(runs: (Int, Int)): Unit =
    RepeatedParts.resetRunsForTest()
    withClue(s"$sql: ") {
      check(sql)
      RepeatedParts.runsForTest shouldBe runs
    }

  "a full join of two groups" should "run each group once" in {
    Vector("k", "t", "g").foreach(key => shared(full(key))((2, 0)))
  }

  it should "be right with two keys, and with distinct rows" in {
    shared(
      """SELECT COUNT(*), COUNT(x.k), COUNT(y.k), SUM(x.g), SUM(y.g)
        |FROM (SELECT k, g FROM a GROUP BY k, g) x
        |FULL OUTER JOIN (SELECT DISTINCT k, g FROM b) y ON x.k = y.k AND x.g = y.g""".stripMargin,
    )((2, 0))
  }

  it should "run each group once when a join filters its scan" in {
    // The join leaves a filter on the scan it reads, and the group is the same one after that.
    def side(table: String, name: String) =
      s"""(SELECT t.k, t.g, COUNT(*) AS c FROM $table t, (SELECT k, MAX(g) AS g FROM b WHERE k < 1300 GROUP BY k) d
         |WHERE t.k = d.k AND d.g > 3 GROUP BY t.k, t.g) $name""".stripMargin
    shared(
      s"""SELECT COUNT(x.k), COUNT(y.k), SUM(x.c), SUM(y.c)
         |FROM ${side("a", "x")} FULL OUTER JOIN ${side(
          "b",
          "y",
        )} ON x.k = y.k AND x.g = y.g""".stripMargin,
    )((2, 0))
  }

  it should "be right when a side is empty" in
    Vector("WHERE n < 0", "WHERE k IS NULL").foreach { where =>
      check(
        s"""SELECT COUNT(*), COUNT(x.s), SUM(y.s)
           |FROM (SELECT k, SUM(n) AS s FROM a $where GROUP BY k) x
           |FULL OUTER JOIN (SELECT k, SUM(n) AS s FROM b GROUP BY k) y ON x.k = y.k""".stripMargin,
      )
      check(
        s"""SELECT COUNT(*), COUNT(x.s), COUNT(y.s)
           |FROM (SELECT k, SUM(n) AS s FROM a $where GROUP BY k) x
           |FULL OUTER JOIN (SELECT k, SUM(n) AS s FROM b $where GROUP BY k) y ON x.k = y.k""".stripMargin,
      )
    }

  "groups that differ" should "not be shared" in {
    shared(
      """SELECT g, SUM(n) FROM a GROUP BY g UNION ALL SELECT g, SUM(n) FROM b GROUP BY g
        |UNION ALL SELECT g, MAX(n) FROM a GROUP BY g
        |UNION ALL SELECT g, SUM(n) FROM a WHERE k > 9 GROUP BY g""".stripMargin,
    )((0, 0))
  }

  "a group that is there twice" should "run once, with other steps above each place" in {
    shared(
      """SELECT g, s FROM (SELECT g, SUM(n) AS s FROM a GROUP BY g) x WHERE s > 300000
        |UNION ALL SELECT h + 1, t FROM (SELECT g AS h, SUM(n) AS t FROM a GROUP BY g) y""".stripMargin,
    )((1, 0))
  }

  "groups that are too large to keep" should "run in each place" in {
    val before = EngineConfig.get
    try
      EngineConfig.set(before.copy(threadPoolSize = 2, spillEnabled = true))
      QueryOptions.using(QueryOptions(memoryLimitBytes = Some(3L << 20))) {
        RepeatedParts.resetRunsForTest()
        check("SELECT COUNT(*), SUM(s) FROM (SELECT k, t, SUM(n) AS s FROM a GROUP BY k, t) x")
        check(
          """SELECT COUNT(*), SUM(x.s), SUM(y.s) FROM (SELECT k, g, SUM(n) AS s FROM a GROUP BY k, g) x
            |FULL OUTER JOIN (SELECT k, g, SUM(n) AS s FROM b GROUP BY k, g) y
            |ON x.k = y.k AND x.g = y.g""".stripMargin,
        )
        RepeatedParts.runsForTest._2 should be > 0
      }
    finally EngineConfig.set(before)
  }
