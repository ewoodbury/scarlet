package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.sql.{Connection, DriverManager}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1112: DuckDB-written Parquet files with zero rows, entirely NULL columns, one row in
 * total, and many one-row row groups (`ROW_GROUP_SIZE 1`). Each file is read with
 * [[ParquetReader]] and checked against DuckDB reading the same file, for a projection, a filter,
 * a scalar count and a grouped aggregate.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
final class TestParquetDuckDbEmptyAndTinyFiles1112
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll:

  private var dir: Path = null
  private var connection: Connection = null

  override def beforeAll(): Unit =
    super.beforeAll()
    dir = Files.createTempDirectory("scarlet-parquet-1112")
    connection = DriverManager.getConnection("jdbc:duckdb:")
    val statement = connection.createStatement()
    val specs = Vector(
      ("empty", "SELECT 1 AS id, 'x' AS txt, CAST(1.5 AS DOUBLE) AS f WHERE false", 20000),
      (
        "allnull",
        "SELECT NULL::INTEGER AS id, NULL::VARCHAR AS txt, NULL::DOUBLE AS f FROM range(5) AS t(i)",
        20000,
      ),
      ("onerow", "SELECT 42 AS id, 'only' AS txt, CAST(1.5 AS DOUBLE) AS f", 20000),
      (
        "manyone",
        "SELECT CAST(i AS INTEGER) AS id, 'row-' || i AS txt, CAST(i * 0.5 AS DOUBLE) AS f FROM range(20) AS t(i)",
        1,
      ),
    )
    specs.foreach { (name, query, size) =>
      val _ = statement.execute(
        s"COPY ($query) TO '${dir.resolve(s"$name.parquet")}' (FORMAT PARQUET, ROW_GROUP_SIZE $size)",
      )
    }

  override def afterAll(): Unit =
    try
      connection.close()
      Files.list(dir).forEach(Files.delete)
      Files.delete(dir)
    finally super.afterAll()

  private val fields = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("txt", ColumnKind.Utf8),
    ColumnField("f", ColumnKind.Float64),
  )

  private def duckRows(name: String, sql: String): Vector[String] =
    val rows = connection
      .createStatement()
      .executeQuery(
        sql.replace("from t", s"from read_parquet('${dir.resolve(s"$name.parquet")}')"),
      )
    try
      val width = rows.getMetaData.getColumnCount
      Iterator
        .continually(rows)
        .takeWhile(_.next())
        .map(r =>
          (1 to width).map(i => Option(r.getObject(i)).fold("null")(v => s"$v")).mkString("|"),
        )
        .toVector
    finally rows.close()

  private def scarletRows(name: String, sql: String): Vector[String] =
    Sql.run(
      sql,
      Map("t" -> Dataset.fromSource(ParquetReader.source(dir.resolve(s"$name.parquet"), fields))),
    ) match
      case QueryResult.Rows(ds) => ds.collect().map(_.cells.map(cellText).mkString("|")).toVector
      case QueryResult.Value(value, _) => Vector(value.fold("null")(v => s"$v"))

  private def cellText(cell: Cell): String = cell match
    case Cell.Null => "null"
    case Cell.Int32(v) => s"$v"
    case Cell.Int64(v) => s"$v"
    case Cell.Float64(v) => s"$v"
    case Cell.Utf8(v) => v
    case other => s"<$other>"

  private def agree(name: String, sql: String): Unit =
    scarletRows(name, sql) shouldBe duckRows(name, sql)

  private def agreeUnordered(name: String, sql: String): Unit =
    scarletRows(name, sql).sorted shouldBe duckRows(name, sql).sorted

  private val files = List("empty", "allnull", "onerow", "manyone")

  "projections" should "match DuckDB on every file" in {
    files.foreach(name => agree(name, "select id, txt, f from t order by id"))
  }

  "filters" should "match DuckDB on every file" in {
    files.foreach(name => agree(name, "select id, txt, f from t where id > 3 order by id"))
  }

  "scalar counts" should "match DuckDB on every file" in {
    files.foreach(name => agree(name, "select count(*) from t"))
  }

  "grouped aggregates" should "match DuckDB on every file, group order aside" in {
    files.foreach(name =>
      agreeUnordered(name, "select id, count(*) as c, sum(f) as sf from t group by id"),
    )
  }
