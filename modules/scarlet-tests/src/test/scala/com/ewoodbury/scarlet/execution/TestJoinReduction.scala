package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.sql.{Connection, DriverManager}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Joins that read less, against DuckDB: two keys matched at once, a large table read for the keys
 * of the other side, filters of several joins on one scan, and columns dropped between joins.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
final class TestJoinReduction extends AnyFlatSpec with SqlBatch with Matchers with BeforeAndAfterAll:

  private val int64 = ColumnKind.Int64
  private val specs: Vector[(String, String, Vector[ColumnField])] = Vector(
    (
      "line",
      """SELECT CASE WHEN i % 101 = 0 THEN NULL ELSE CAST((i * 7919) % 90000 AS BIGINT) END AS l_order,
        |       CASE WHEN i % 97 = 0 THEN NULL ELSE CAST(i % 5000 AS BIGINT) END AS l_part,
        |       CAST((i % 5000 + (i % 4) * 7) % 100 AS BIGINT) AS l_supp,
        |       CAST(i % 5000 AS BIGINT) * 1000003 AS l_wide,
        |       CAST(i % 5000 AS INT) AS l_small,
        |       CAST(i % 50 AS DECIMAL(15, 2)) AS l_qty
        |FROM range(120000) t(i)""".stripMargin,
      Vector(
        ColumnField("l_order", int64),
        ColumnField("l_part", int64),
        ColumnField("l_supp", int64),
        ColumnField("l_wide", int64),
        ColumnField("l_small", ColumnKind.Int32),
        ColumnField("l_qty", ColumnKind.Decimal(15, 2)),
      ),
    ),
    (
      "ps",
      """SELECT CASE WHEN i % 89 = 0 THEN NULL ELSE CAST(i // 4 AS BIGINT) END AS ps_part,
        |       CASE WHEN i % 83 = 0 THEN NULL ELSE CAST((i // 4 + (i % 4) * 7) % 100 AS BIGINT) END AS ps_supp,
        |       CAST(i // 4 AS BIGINT) * 1000003 AS ps_wide,
        |       CAST(i // 4 AS INT) AS ps_small,
        |       CAST(i % 1000 AS DECIMAL(15, 2)) AS ps_cost
        |FROM range(20000) t(i)""".stripMargin,
      Vector(
        ColumnField("ps_part", int64),
        ColumnField("ps_supp", int64),
        ColumnField("ps_wide", int64),
        ColumnField("ps_small", ColumnKind.Int32),
        ColumnField("ps_cost", ColumnKind.Decimal(15, 2)),
      ),
    ),
    (
      "orders",
      """SELECT CAST(i AS BIGINT) AS o_key, CAST(i % 400 AS INT) AS o_day,
        |       CASE WHEN i % 7 = 0 THEN NULL ELSE 'clerk ' || CAST(i % 30 AS VARCHAR) END AS o_clerk
        |FROM range(80000) t(i)""".stripMargin,
      Vector(
        ColumnField("o_key", int64),
        ColumnField("o_day", ColumnKind.Int32),
        ColumnField("o_clerk", ColumnKind.Utf8),
      ),
    ),
    (
      "supp",
      "SELECT CAST(i AS BIGINT) AS s_key, CAST(i % 10 AS INT) AS s_area FROM range(100) t(i)",
      Vector(ColumnField("s_key", int64), ColumnField("s_area", ColumnKind.Int32)),
    ),
  )

  private var dir: Path = null
  private var connection: Connection = null

  override def beforeAll(): Unit =
    super.beforeAll()
    dir = Files.createTempDirectory("join-reduction")
    connection = DriverManager.getConnection("jdbc:duckdb:")
    val statement = connection.createStatement()
    specs.foreach { (name, query, _) =>
      val path = dir.resolve(s"$name.parquet")
      val _ =
        statement.execute(s"COPY ($query) TO '$path' (FORMAT PARQUET, ROW_GROUP_SIZE 20000)")
      statement.execute(s"CREATE VIEW $name AS SELECT * FROM read_parquet('$path')")
    }

  override def afterAll(): Unit =
    connection.close()
    val files = Files.list(dir)
    try files.forEach(path => Files.delete(path))
    finally files.close()
    Files.delete(dir)
    super.afterAll()

  private def tables: Map[String, Dataset[Row]] =
    specs.map { (name, _, fields) =>
      name -> Dataset.fromSource(ParquetReader.source(dir.resolve(s"$name.parquet"), fields))
    }.toMap

  private def duck(sql: String): Vector[String] =
    val rows = connection.createStatement().executeQuery(sql)
    val width = rows.getMetaData.getColumnCount
    Iterator
      .continually(rows)
      .takeWhile(_.next())
      .map(r => (1 to width).map(i => Option(r.getObject(i)).fold("null")(v => s"$v")).mkString("|"))
      .toVector

  private def text(cell: Cell): String = cell match
    case Cell.Null => "null"
    case Cell.Int32(v) => s"$v"
    case Cell.Int64(v) => s"$v"
    case Cell.Utf8(v) => v
    case Cell.Decimal(_, scale, v) => java.math.BigDecimal.valueOf(v, scale).toPlainString
    case other => fail(s"unexpected $other")

  private def check(sql: String): Unit =
    val found = Sql.run(sql, tables) match
      case QueryResult.Rows(rows) => rows.collect().map(_.cells.map(text).mkString("|")).toVector
      case other => fail(s"unexpected $other")
    val wanted = duck(sql)
    wanted.nonEmpty shouldBe true
    found.sorted shouldBe wanted.sorted

  "a join on two keys" should "match both, with nulls on each side" in
    check(
      """SELECT l_supp, count(*) AS n, sum(l_qty * ps_cost) AS cost FROM line, ps
        |WHERE l_part = ps_part AND l_supp = ps_supp GROUP BY l_supp""".stripMargin,
    )

  it should "match a key past 32 bits, and an int key beside a long one" in {
    check(
      """SELECT l_supp, count(*) AS n, sum(ps_cost) AS cost FROM line, ps
        |WHERE l_wide = ps_wide AND l_supp = ps_supp GROUP BY l_supp""".stripMargin,
    )
    check(
      """SELECT l_supp, count(*) AS n, sum(ps_cost) AS cost FROM line, ps
        |WHERE l_small = ps_small AND l_supp = ps_supp GROUP BY l_supp""".stripMargin,
    )
  }

  it should "agree when the second equality is above an outer join" in
    check(
      """SELECT l_supp, count(*) AS n, count(ps_cost) AS matched, sum(ps_cost) AS cost
        |FROM line LEFT JOIN ps ON l_part = ps_part WHERE l_supp = ps_supp GROUP BY l_supp""".stripMargin,
    )

  "a large table read whole" should "give the rows the other side has" in {
    check(
      """SELECT o_clerk, count(*) AS n, sum(l_qty) AS qty FROM line, ps, orders
        |WHERE l_part = ps_part AND l_supp = ps_supp AND l_order = o_key AND ps_cost < 100
        |GROUP BY o_clerk""".stripMargin,
    )
    check(
      """SELECT l_part, o_day, o_clerk FROM line LEFT JOIN orders ON l_order = o_key
        |WHERE l_qty = 7 AND l_supp < 30""".stripMargin,
    )
  }

  "two filtered joins" should "both filter one scan" in
    check(
      """SELECT s_area, o_day, count(*) AS n, sum(l_qty * ps_cost) AS total
        |FROM line, orders, supp, ps
        |WHERE l_order = o_key AND l_supp = s_key AND ps_part = l_part AND ps_supp = l_supp
        |  AND o_day < 9 AND s_area IN (2, 5) GROUP BY s_area, o_day""".stripMargin,
    )

  "a column computed above a join" should "keep only what later steps read" in
    check(
      """SELECT o_day + 1 AS day, l_qty * ps_cost AS cost, s_area FROM line, orders, supp, ps
        |WHERE l_order = o_key AND l_supp = s_key AND l_part = ps_part AND l_supp = ps_supp
        |  AND l_qty * ps_cost > 40000 AND o_day + s_area > 100""".stripMargin,
    )
