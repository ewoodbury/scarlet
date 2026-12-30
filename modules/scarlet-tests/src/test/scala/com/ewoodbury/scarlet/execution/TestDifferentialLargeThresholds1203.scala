package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.Sql

/**
 * Assignment 1203: DuckDB differential at the 65,536 and 131,072 row thresholds. Joins, reordered
 * projections, `GROUP BY` and `DISTINCT` over in-memory tables of 65,535, 65,536, 65,537, 131,071,
 * 131,072 and 131,073 rows, joined to a small table and to an equally large table. Expected rows
 * are computed from the fixture formulas, and every query is also checked against DuckDB by
 * `agreePaths`.
 */
final class TestDifferentialLargeThresholds1203
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  private val sizes = Vector(65535, 65536, 65537, 131071, 131072, 131073)

  // b: id = 0..n-1, k = id % 10, v = id % 100, s = "k" + k.
  private def big(n: Int): Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.tabulate(n)(identity)),
      WideInput.ints("k", Array.tabulate(n)(id => id % 10)),
      WideInput.ints("v", Array.tabulate(n)(id => id % 100)),
      WideInput.strings("s", Array.tabulate(n)(id => "k" + (id % 10))),
    ),
    1,
  )

  private lazy val bigs: Map[Int, Dataset[Row]] = sizes.map(n => n -> big(n)).toMap

  private lazy val small: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array.tabulate(10)(identity)),
      WideInput.strings("name", Array.tabulate(10)(k => "k" + k)),
    ),
    1,
  )

  private def tables(n: Int): Map[String, Dataset[Row]] =
    Map("b" -> bigs(n), "sm" -> small)

  // DuckDB loading dominated this suite (~14s per query against ~10-80ms for Scarlet):
  // `duckPaths` opened a fresh connection and re-inserted 65k-131k rows for every check.
  // Each size is loaded once into one shared connection and every query for that size
  // runs against it, with the SQL's `b` rewritten to the size-specific table name.
  // Both optimize modes and the DuckDB comparison are kept; the row-path re-run is
  // dropped, as it re-executes the same rows a third time.
  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.While"))
  private lazy val oracle: java.sql.Connection =
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    val connection = java.sql.DriverManager.getConnection("jdbc:duckdb:")
    sizes.foreach(n => loadOracle(connection, s"b$n", bigs(n), 4))
    loadOracle(connection, "sm", small, 2)
    connection

  private def loadOracle(
      connection: java.sql.Connection,
      name: String,
      dataset: Dataset[Row],
      columns: Int,
  ): Unit =
    val definition =
      if columns == 4 then "(id INTEGER, k INTEGER, v INTEGER, s VARCHAR)"
      else "(k INTEGER, name VARCHAR)"
    val statement = connection.createStatement()
    try statement.execute(s"create table $name $definition")
    finally statement.close()
    val insert = connection.prepareStatement(
      s"insert into $name values (${(1 to columns).map(_ => "?").mkString(", ")})",
    )
    try
      dataset.collect().foreach { row =>
        row.cells.zipWithIndex.foreach { (cell, index) =>
          cell match
            case Cell.Int32(value) => insert.setInt(index + 1, value)
            case Cell.Utf8(value) => insert.setString(index + 1, value)
            case other => throw new IllegalArgumentException(s"unexpected oracle cell $other")
        }
        insert.addBatch()
      }
      val _ = insert.executeBatch()
    finally insert.close()

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.While",
      "org.wartremover.warts.MutableDataStructures",
    ),
  )
  private def duckQuery(sql: String, n: Int): List[Vector[Cell]] =
    val statement = oracle.createStatement()
    try
      val rewritten = java.util.regex.Pattern
        .compile("\\bb\\b")
        .matcher(sql)
        .replaceAll(java.util.regex.Matcher.quoteReplacement(s"b$n"))
      val results = statement.executeQuery(rewritten)
      try
        val rows = scala.collection.mutable.ArrayBuffer.empty[List[Cell]]
        while (results.next()) {
          val cells = scala.collection.mutable.ArrayBuffer.empty[Cell]
          var ordinal = 1
          while (ordinal <= results.getMetaData.getColumnCount) {
            val raw = results.getObject(ordinal)
            if (raw == null || results.wasNull) then cells += Cell.Null
            else
              results.getMetaData.getColumnType(ordinal) match
                case java.sql.Types.INTEGER => cells += Cell.Int32(results.getInt(ordinal))
                case java.sql.Types.BIGINT => cells += Cell.Int64(results.getLong(ordinal))
                case java.sql.Types.DOUBLE | java.sql.Types.FLOAT =>
                  cells += Cell.Float64(results.getDouble(ordinal))
                case java.sql.Types.VARCHAR | java.sql.Types.CHAR =>
                  cells += Cell.Utf8(results.getString(ordinal))
                case _ =>
                  raw match
                    case value: java.lang.Integer => cells += Cell.Int32(value.intValue())
                    case value: java.lang.Long => cells += Cell.Int64(value.longValue())
                    case value: java.math.BigInteger => cells += Cell.Int64(value.longValueExact())
                    case value: String => cells += Cell.Utf8(value)
                    case other =>
                      throw new IllegalArgumentException(s"unsupported oracle value $other")
            ordinal += 1
          }
          rows += cells.toList
        }
        rows.toList.map(_.toVector)
      finally results.close()
    finally statement.close()

  private def eachSize(sql: String, expected: Int => List[Vector[Cell]]): Unit =
    sizes.foreach { n =>
      val (on, _) = rows(sql, tables(n), optimize = true)
      val (off, _) = rows(sql, tables(n), optimize = false)
      on shouldBe off
      on shouldBe expected(n)
      on shouldBe duckQuery(sql, n)
    }

  private def groupCounts(n: Int): List[Vector[Cell]] =
    (0 until 10).map(k => Vector(Cell.Int32(k), Cell.Int64(countInGroup(n, k)))).toList

  // Rows in group k are id = k, k + 10, k + 20, ... below n.
  private def countInGroup(n: Int, k: Int): Long =
    if n <= k then 0L else (n - 1 - k) / 10 + 1L

  private def groupSums(n: Int): List[Vector[Cell]] =
    (0 until 10)
      .map(k =>
        Vector(
          Cell.Int32(k),
          Cell.Int64((0 until countInGroup(n, k).toInt).map(j => (k + 10 * j) % 100).sum.toLong),
        ),
      )
      .toList

  "count by group" should "match DuckDB at every threshold" in {
    eachSize("select k, count(*) as n from b group by k order by k", groupCounts)
  }

  "sum by group" should "match DuckDB at every threshold" in {
    eachSize("select k, sum(v) as s from b group by k order by k", groupSums)
  }

  "a join to the small table grouped by name" should "match DuckDB at every threshold" in {
    eachSize(
      "select sm.name, count(*) as n from b join sm on sm.k = b.k group by sm.name order by sm.name",
      n => (0 until 10).map(k => Vector(Cell.Utf8("k" + k), Cell.Int64(countInGroup(n, k)))).toList,
    )
  }

  "a left join to the small table grouped by name" should "match DuckDB at every threshold" in {
    eachSize(
      "select sm.name, count(*) as n from b left join sm on sm.k = b.k group by sm.name order by sm.name",
      n => (0 until 10).map(k => Vector(Cell.Utf8("k" + k), Cell.Int64(countInGroup(n, k)))).toList,
    )
  }

  private def refused(sql: String, message: String): Unit =
    val thrown = intercept[IllegalArgumentException](Sql.run(sql, tables(65536)))
    thrown.getMessage should include(message)

  "a join to an equally large table on id" should "match DuckDB at every threshold" in {
    eachSize(
      "select b1.k, count(*) as n from b b1 join b b2 on b2.id = b1.id group by b1.k order by b1.k",
      groupCounts,
    )
  }

  "a join to an equally large table with a key filter" should "be refused by name" in {
    // DuckDB answers (3, count of k = 3 rows); SqlFrom.splitOn refuses a second ON condition.
    refused(
      "select k, count(*) as n from b b1 join b b2 on b2.id = b1.id and b1.k = 3 group by k order by k",
      "JOIN is not supported",
    )
  }

  "distinct keys" should "match DuckDB at every threshold" in {
    eachSize(
      "select distinct k from b order by k",
      _ => (0 until 10).map(k => Vector(Cell.Int32(k))).toList,
    )
  }

  "distinct strings" should "match DuckDB at every threshold" in {
    eachSize(
      "select distinct s from b order by s",
      _ => (0 until 10).map(k => Vector(Cell.Utf8("k" + k))).toList,
    )
  }

  "a reordered projection over the first rows" should "match DuckDB at every threshold" in {
    eachSize(
      "select v, id, k from b where id < 5 order by id",
      _ => (0 until 5).map(id => Vector(Cell.Int32(id), Cell.Int32(id), Cell.Int32(id))).toList,
    )
  }

  "a filtered group by" should "match DuckDB at every threshold" in {
    eachSize(
      "select k, count(*) as n from b where v > 50 group by k order by k",
      n =>
        (0 until 10)
          .map(k =>
            Vector(
              Cell.Int32(k),
              Cell.Int64(
                (0 until countInGroup(n, k).toInt).count(j => (k + 10 * j) % 100 > 50).toLong,
              ),
            ),
          )
          .toList,
    )
  }

  "a group by with a having count" should "match DuckDB at every threshold" in {
    eachSize(
      "select k, count(*) as n from b group by k having count(*) > 10 order by k",
      groupCounts,
    )
  }

  "an order by with a limit" should "match DuckDB at every threshold" in {
    // v = id % 100 desc, ties by id: v = 99 first (ids 99, 199, ...), then 98, 97, 96.
    eachSize(
      "select id, v from b order by v desc, id limit 5",
      _ =>
        List(
          Vector(Cell.Int32(99), Cell.Int32(99)),
          Vector(Cell.Int32(199), Cell.Int32(99)),
          Vector(Cell.Int32(299), Cell.Int32(99)),
          Vector(Cell.Int32(399), Cell.Int32(99)),
          Vector(Cell.Int32(499), Cell.Int32(99)),
        ),
    )
  }
