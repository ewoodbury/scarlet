package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/** Groups on a decimal beside other keys, against DuckDB, with many groups and with few. */
final class TestDecimalKeyGroup extends AnyFlatSpec with SqlBatch with DuckTables:

  override protected val specs: Vector[(String, String, Vector[ColumnField])] = Vector(
    (
      "bills",
      """SELECT i AS id,
        |       (i * 7919) % 50021 AS person,
        |       CASE WHEN i % 13 = 0 THEN NULL
        |            ELSE CAST(((i * 7919) % 50021 - 25000) / 100.0 AS DECIMAL(12, 2)) END AS owed,
        |       CAST(i % 5 - 2 AS DECIMAL(4, 1)) AS rate,
        |       CASE WHEN i % 17 = 0 THEN NULL ELSE 'name ' || CAST((i * 7919) % 50021 AS VARCHAR) END AS name,
        |       CAST(i % 10007 AS DECIMAL(12, 2)) AS paid,
        |       CAST(i % 2 AS INT) AS odd
        |FROM range(150000) t(i)""".stripMargin,
      Vector(
        ColumnField("id", ColumnKind.Int64),
        ColumnField("person", ColumnKind.Int64),
        ColumnField("owed", ColumnKind.Decimal(12, 2)),
        ColumnField("rate", ColumnKind.Decimal(4, 1)),
        ColumnField("name", ColumnKind.Utf8),
        ColumnField("paid", ColumnKind.Decimal(12, 2)),
        ColumnField("odd", ColumnKind.Int32),
      ),
    ),
  )

  private val keyLists =
    Vector("owed, person", "person, owed, name", "name, owed", "owed, rate", "rate, name", "owed")

  "a group with a decimal key" should "agree when every group is shown" in
    keyLists.foreach { keys =>
      check(
        s"SELECT $keys, count(*) AS c, sum(paid) AS s, min(id) AS low, max(paid) AS high, count(name) AS n FROM bills GROUP BY $keys",
      )
      check(s"SELECT $keys, count(*) AS c FROM bills GROUP BY $keys")
    }

  it should "agree when only the first groups are shown" in
    keyLists.foreach(keys =>
      check(
        s"SELECT $keys, sum(paid) AS s, max(id) AS last FROM bills GROUP BY $keys ORDER BY last DESC LIMIT 20",
      ),
    )

  it should "agree when there are few groups" in {
    check(
      "SELECT rate, odd, count(*) AS c, sum(paid) AS s FROM bills GROUP BY rate, odd",
    )
    check("SELECT rate, sum(paid) AS s, count(owed) AS n FROM bills GROUP BY rate")
  }

  it should "agree with a distinct count, and without a measure" in {
    check(
      "SELECT rate, owed, count(DISTINCT person) AS people FROM bills GROUP BY rate, owed",
    )
    check("SELECT DISTINCT rate, owed FROM bills")
  }

  it should "agree above a join" in
    check(
      """SELECT a.person, a.owed, a.name, sum(b.paid) AS s, max(b.id) AS last
        |FROM bills a JOIN bills b ON a.id = b.person
        |GROUP BY a.person, a.owed, a.name ORDER BY last DESC LIMIT 20""".stripMargin,
    )
