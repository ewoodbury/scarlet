package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/** Groups on keys that repeat in nearby rows but not across the file, against DuckDB. */
final class TestNearbyGroup extends AnyFlatSpec with SqlBatch with DuckTables:

  // A user makes about ten rows in a row and comes back in later parts of the file, out of order.
  override protected val specs: Vector[(String, String, Vector[ColumnField])] = Vector(
    (
      "visits",
      """SELECT CASE WHEN u % 211 = 0 THEN NULL ELSE u * 4294967311 END AS person,
        |       CASE WHEN u % 7 = 0 THEN NULL ELSE CAST(u % 60 AS INT) END AS region,
        |       CASE WHEN u % 13 = 0 THEN NULL WHEN u % 3 = 0 THEN 'phrase ' || CAST(u AS VARCHAR) ELSE '' END AS phrase,
        |       CASE WHEN i % 5 = 0 THEN NULL ELSE CAST(i % 1000 - 500 AS INT) END AS width,
        |       i AS id
        |FROM (SELECT i, ((i // 10) * 7919) % 9001 AS u FROM range(180000) t(i))""".stripMargin,
      Vector(
        ColumnField("person", ColumnKind.Int64),
        ColumnField("region", ColumnKind.Int32),
        ColumnField("phrase", ColumnKind.Utf8),
        ColumnField("width", ColumnKind.Int32),
        ColumnField("id", ColumnKind.Int64),
      ),
    ),
  )

  /** Agrees with DuckDB, and no row goes to the exchange without a fold. */
  private def folded(sql: String): Unit =
    val before = FusedScanGroup.directExchangeRunsForTest
    check(sql)
    (FusedScanGroup.directExchangeRunsForTest > before) shouldBe false

  "a group of nearby rows" should "count and add over one number" in
    folded(
      "SELECT person, count(*) AS n, count(width) AS w, sum(width) AS total, min(width) AS low, max(id) AS last FROM visits GROUP BY person",
    )

  it should "count over one text" in
    folded("SELECT phrase, count(*) AS n FROM visits GROUP BY phrase")

  it should "group by two numbers, and by a number and a text" in {
    folded(
      "SELECT person, region, count(*) AS n, sum(width) AS total FROM visits GROUP BY person, region",
    )
    folded(
      "SELECT person, phrase, count(*) AS n, min(id) AS first FROM visits GROUP BY person, phrase",
    )
  }

  it should "count distinct values" in {
    folded(
      "SELECT count(DISTINCT person) AS people, count(DISTINCT phrase) AS phrases FROM visits",
    )
    folded(
      "SELECT region, count(DISTINCT person) AS people, count(*) AS n FROM visits GROUP BY region",
    )
  }
