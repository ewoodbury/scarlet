package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** A group over a left join, with its right side grouped first, against DuckDB. */
final class TestGroupBelowJoin extends AnyFlatSpec with SqlBatch with Matchers:

  // Customers repeat, some keys are null, and some have no order. Orders have null and unknown
  // customers and null values, and a note that only the `LIKE` reads.
  private val customers =
    """SELECT CASE WHEN i % 50 = 0 THEN NULL ELSE CAST(i % 900 AS BIGINT) END AS ck,
      |       CAST(i % 7 AS INT) AS region
      |FROM range(1500) t(i)""".stripMargin
  private val orders =
    """SELECT CASE WHEN i % 11 = 0 THEN NULL ELSE CAST((i * 7919) % 700 AS BIGINT) END AS ok,
      |       CASE WHEN i % 17 = 0 THEN NULL ELSE CAST(i AS BIGINT) END AS id,
      |       CASE WHEN i % 3 = 0 THEN NULL ELSE CAST(i % 1000 - 500 AS INT) END AS n,
      |       CASE WHEN i % 5 = 0 THEN NULL ELSE CAST(i % 997 AS DECIMAL(18, 2)) END AS price,
      |       CAST(i AS DOUBLE) / 8 AS f,
      |       CASE WHEN i % 13 = 0 THEN NULL
      |            ELSE 'order ' || CAST(i AS VARCHAR) || CASE WHEN i % 4 = 0 THEN ' is special' ELSE ' is plain' END
      |                 || CASE WHEN i % 8 = 0 THEN ' with requests' ELSE ' specialrequest' END END AS note
      |FROM range(40000) t(i)""".stripMargin

  private val customerFields =
    Vector(ColumnField("ck", ColumnKind.Int64), ColumnField("region", ColumnKind.Int32))
  private val orderFields = Vector(
    ColumnField("ok", ColumnKind.Int64),
    ColumnField("id", ColumnKind.Int64),
    ColumnField("n", ColumnKind.Int32),
    ColumnField("price", ColumnKind.Decimal(18, 2)),
    ColumnField("f", ColumnKind.Float64),
    ColumnField("note", ColumnKind.Utf8),
  )

  private def withTables(
      use: (Map[String, Dataset[Row]], String => Vector[Vector[String]]) => Unit,
  ): Unit =
    val dir = Files.createTempDirectory("group-below-join")
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      def write(name: String, query: String): Path =
        val path = dir.resolve(s"$name.parquet")
        val _ =
          statement.execute(s"COPY ($query) TO '$path' (FORMAT PARQUET, ROW_GROUP_SIZE 10000)")
        val _ = statement.execute(s"CREATE VIEW $name AS SELECT * FROM read_parquet('$path')")
        path
      val c = write("c", customers)
      val o = write("o", orders)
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
        Map(
          "c" -> Dataset.fromSource(ParquetReader.source(c, customerFields)),
          "o" -> Dataset.fromSource(ParquetReader.source(o, orderFields)),
        ),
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

  private def check(sql: String, below: Boolean): Unit =
    withTables { (tables, duck) =>
      val before = GroupBelowJoin.rewritesForTest
      val found = Sql.run(sql, tables) match
        case QueryResult.Rows(rows) => rows.collect().map(_.cells.map(text)).toVector
        case other => fail(s"unexpected $other")
      found.sortBy(_.mkString("|")) shouldBe duck(sql).sortBy(_.mkString("|"))
      (GroupBelowJoin.rewritesForTest > before) shouldBe below
    }

  "a group over a left join" should "count, add and compare each customer's orders" in {
    check(
      """SELECT ck, count(id) AS orders, count(n) AS numbers, count(*) AS every, sum(n) AS total,
        |       min(n) AS low, max(n) AS high, sum(price) AS paid, min(price) AS least
        |FROM c LEFT JOIN o ON ck = ok GROUP BY ck""".stripMargin,
      below = true,
    )
  }

  it should "group by a left column that is not the join key" in {
    check(
      "SELECT region, count(id) AS orders, count(*) AS every, sum(price) AS paid FROM c LEFT JOIN o ON ck = ok GROUP BY region",
      below = true,
    )
  }

  it should "keep a filter on the right side of the join" in {
    check(
      "SELECT ck, count(id) AS orders FROM c LEFT JOIN o ON ck = ok AND note NOT LIKE '%special%requests%' GROUP BY ck",
      below = true,
    )
    check(
      "SELECT ck, count(id) AS orders FROM c LEFT JOIN o ON ck = ok AND note LIKE '%special %' AND note NOT LIKE '%9%' GROUP BY ck",
      below = true,
    )
  }

  it should "join first for a float sum, a distinct count, and a measure of the left side" in {
    check(
      "SELECT ck, max(f) AS most, count(id) AS orders FROM c LEFT JOIN o ON ck = ok GROUP BY ck",
      below = false,
    )
    check(
      "SELECT ck, count(DISTINCT n) AS numbers FROM c LEFT JOIN o ON ck = ok GROUP BY ck",
      below = false,
    )
    check(
      "SELECT ck, sum(region) AS regions, count(id) AS orders FROM c LEFT JOIN o ON ck = ok GROUP BY ck",
      below = false,
    )
  }
