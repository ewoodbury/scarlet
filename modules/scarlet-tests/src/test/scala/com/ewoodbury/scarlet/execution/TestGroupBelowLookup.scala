package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** A group over joins with small tables, with the large input grouped first, against DuckDB. */
final class TestGroupBelowLookup extends AnyFlatSpec with SqlBatch with Matchers:

  // Some sales have no day or store, or one that is not in its table. One day is in its table
  // twice, and some stores have no state.
  private val sales =
    """SELECT CASE WHEN i % 31 = 0 THEN NULL ELSE CAST((i * 7919) % 205 AS BIGINT) END AS day,
      |       CASE WHEN i % 29 = 0 THEN NULL ELSE CAST(i % 9 AS INT) END AS store,
      |       CASE WHEN i % 3 = 0 THEN NULL ELSE CAST(i % 1000 - 500 AS INT) END AS n,
      |       CASE WHEN i % 5 = 0 THEN NULL ELSE CAST(i % 997 AS DECIMAL(7, 2)) END AS price,
      |       CAST(i AS BIGINT) AS id,
      |       CAST(i AS DOUBLE) / 8 AS f
      |FROM range(40000) t(i)""".stripMargin
  private val days =
    """SELECT CAST(i % 200 AS BIGINT) AS d, CAST(i // 7 AS INT) AS wk,
      |       ['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun'][i % 7 + 1] AS name
      |FROM range(201) t(i)""".stripMargin
  private val stores =
    """SELECT CAST(i AS INT) AS s, CASE WHEN i % 4 = 3 THEN NULL ELSE 'state ' || i % 3 END AS state,
      |       CAST(i * 10 AS INT) AS size, CAST(i % 2 AS INT) AS owner
      |FROM range(8) t(i)""".stripMargin
  private val owners =
    "SELECT CAST(i AS INT) AS o, 'owner ' || i AS label FROM range(2) t(i)"

  private val fields = Map(
    "sales" -> Vector(
      ColumnField("day", ColumnKind.Int64),
      ColumnField("store", ColumnKind.Int32),
      ColumnField("n", ColumnKind.Int32),
      ColumnField("price", ColumnKind.Decimal(7, 2)),
      ColumnField("id", ColumnKind.Int64),
      ColumnField("f", ColumnKind.Float64),
    ),
    "days" -> Vector(
      ColumnField("d", ColumnKind.Int64),
      ColumnField("wk", ColumnKind.Int32),
      ColumnField("name", ColumnKind.Utf8),
    ),
    "stores" -> Vector(
      ColumnField("s", ColumnKind.Int32),
      ColumnField("state", ColumnKind.Utf8),
      ColumnField("size", ColumnKind.Int32),
      ColumnField("owner", ColumnKind.Int32),
    ),
    "owners" -> Vector(ColumnField("o", ColumnKind.Int32), ColumnField("label", ColumnKind.Utf8)),
  )

  private def withTables(
      use: (Map[String, Dataset[Row]], String => Vector[Vector[String]]) => Unit,
  ): Unit =
    val dir = Files.createTempDirectory("group-below-lookup")
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      def write(name: String, query: String): Path =
        val path = dir.resolve(s"$name.parquet")
        val _ =
          statement.execute(s"COPY ($query) TO '$path' (FORMAT PARQUET, ROW_GROUP_SIZE 10000)")
        val _ = statement.execute(s"CREATE VIEW $name AS SELECT * FROM read_parquet('$path')")
        path
      val paths = Vector("sales" -> sales, "days" -> days, "stores" -> stores, "owners" -> owners)
        .map((name, query) => name -> write(name, query))
      def duck(sql: String): Vector[Vector[String]] =
        val rows = statement.executeQuery(sql)
        val width = rows.getMetaData.getColumnCount
        Iterator
          .continually(rows)
          .takeWhile(_.next())
          .map(r =>
            (1 to width).map(i => Option(r.getObject(i)).fold("null")(v => s"$v")).toVector,
          )
          .toVector
      use(
        paths.map((name, path) =>
          name -> Dataset.fromSource(ParquetReader.source(path, fields(name))),
        ).toMap,
        duck,
      )
    finally
      connection.close()
      val files = Files.list(dir)
      try files.forEach(path => Files.delete(path))
      finally files.close()
      Files.delete(dir)

  private def text(cell: Cell): String = cell match
    case Cell.Null => "null"
    case Cell.Int32(v) => s"$v"
    case Cell.Int64(v) => s"$v"
    case Cell.Float64(v) => s"$v"
    case Cell.Utf8(v) => v
    case Cell.Decimal(_, scale, v) => java.math.BigDecimal.valueOf(v, scale).toPlainString
    case other => fail(s"unexpected $other")

  private def check(below: Boolean)(queries: String*): Unit =
    withTables { (tables, duck) =>
      queries.foreach { sql =>
        withClue(s"$sql: ") {
          val before = GroupBelowLookup.rewritesForTest
          val found = Sql.run(sql, tables) match
            case QueryResult.Rows(rows) => rows.collect().map(_.cells.map(text)).toVector
            case other => fail(s"unexpected $other")
          found.sortBy(_.mkString("|")) shouldBe duck(sql).sortBy(_.mkString("|"))
          (GroupBelowLookup.rewritesForTest > before) shouldBe below
        }
      }
    }

  "a group by a column of a small table" should "add, count and compare the sales" in {
    check(below = true)(
      """SELECT wk, count(*) AS every, count(n) AS numbers, sum(n) AS total, min(n) AS low,
        |       max(id) AS high, sum(price) AS paid, min(price) AS least
        |FROM sales, days WHERE day = d GROUP BY wk""".stripMargin,
      "SELECT state, count(*) AS every, sum(price) AS paid FROM sales JOIN stores ON store = s GROUP BY state",
      "SELECT upper(state) AS u, sum(id) AS ids FROM sales JOIN stores ON store = s GROUP BY upper(state)",
      "SELECT name, store, sum(price) AS paid FROM sales, days WHERE day = d GROUP BY name, store",
    )
  }

  it should "go below several joins, also one on a column of a small table" in {
    check(below = true)(
      """SELECT wk, state, count(*) AS every, sum(n) AS total, max(price) AS most
        |FROM sales, days, stores WHERE day = d AND store = s GROUP BY wk, state""".stripMargin,
      """SELECT label, count(*) AS every, sum(price) AS paid
        |FROM sales, stores, owners WHERE store = s AND owner = o GROUP BY label""".stripMargin,
    )
  }

  it should "sum the arms of a CASE that asks about the small tables" in {
    check(below = true)(
      """SELECT wk, sum(CASE WHEN name = 'mon' THEN price ELSE NULL END) AS mon,
        |       sum(CASE WHEN name = 'tue' THEN price END) AS tue,
        |       sum(CASE WHEN name = 'wed' THEN n ELSE 0 END) AS wed,
        |       sum(CASE WHEN name = 'thu' THEN 1 ELSE 0 END) AS thu,
        |       count(CASE WHEN name = 'fri' THEN n END) AS fri,
        |       count(CASE WHEN name = 'sat' THEN 1 END) AS sat,
        |       max(CASE WHEN name = 'sun' THEN n END) AS sun
        |FROM sales, days WHERE day = d GROUP BY wk""".stripMargin,
      """SELECT state, sum(CASE WHEN wk < 9 THEN n WHEN wk < 20 THEN id ELSE 1 END) AS mixed,
        |       sum(CASE WHEN name = 'mon' OR store = 2 THEN price END) AS part
        |FROM sales, days, stores WHERE day = d AND store = s GROUP BY state""".stripMargin,
    )
  }

  it should "compute a small sum or difference of the sales before the group" in {
    check(below = true)(
      """SELECT state, sum(CASE WHEN id - day <= 300 THEN 1 ELSE 0 END) AS early,
        |       sum(price - price) AS nothing, sum(price + price) AS twice
        |FROM sales, stores WHERE store = s GROUP BY state""".stripMargin,
    )
    check(below = false)(
      "SELECT state, sum(n * n) AS squares FROM sales, stores WHERE store = s GROUP BY state",
    )
  }

  it should "join first when the partial results do not add up" in {
    check(below = false)(
      "SELECT wk, max(f) AS most FROM sales, days WHERE day = d GROUP BY wk",
      "SELECT wk, count(DISTINCT n) AS numbers FROM sales, days WHERE day = d GROUP BY wk",
      "SELECT state, sum(size) AS sizes FROM sales, stores WHERE store = s GROUP BY state",
      "SELECT state, sum(n * size) AS sizes FROM sales, stores WHERE store = s GROUP BY state",
      "SELECT state, sum(CASE WHEN n > size THEN n END) AS big FROM sales, stores WHERE store = s GROUP BY state",
      "SELECT state, sum(CASE WHEN size > 20 THEN 3 END) AS three FROM sales, stores WHERE store = s GROUP BY state",
    )
  }

  it should "join first when few rows share a key or few of them join" in {
    check(below = false)(
      "SELECT state, id, count(*) AS every FROM sales, stores WHERE store = s GROUP BY state, id",
      "SELECT wk, sum(n) AS total FROM sales, days WHERE day = d AND d = 9 GROUP BY wk",
    )
  }

  it should "give no row for no sales, and one for a count without keys" in {
    check(below = false)(
      "SELECT wk, count(*) AS every FROM sales, days WHERE day = d AND id < 0 GROUP BY wk",
      "SELECT count(*) AS every, sum(n) AS total FROM sales, days WHERE day = d HAVING count(*) > 0",
    )
  }
