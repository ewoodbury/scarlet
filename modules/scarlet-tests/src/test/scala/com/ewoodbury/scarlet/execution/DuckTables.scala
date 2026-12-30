package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.sql.{Connection, DriverManager}

import org.scalatest.matchers.should.Matchers
import org.scalatest.{BeforeAndAfterAll, Suite}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, Row}
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Parquet tables that DuckDB writes once for a suite, and queries that must agree with it. */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
trait DuckTables extends BeforeAndAfterAll with Matchers:
  this: Suite =>

  /** Each table's name, the query DuckDB makes it from, and its fields. */
  protected def specs: Vector[(String, String, Vector[ColumnField])]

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
      .map(r =>
        (1 to width).map(i => Option(r.getObject(i)).fold("null")(v => s"$v")).mkString("|"),
      )
      .toVector

  private def text(cell: Cell): String = cell match
    case Cell.Null => "null"
    case Cell.Int32(v) => s"$v"
    case Cell.Int64(v) => s"$v"
    case Cell.Float64(v) => s"$v"
    case Cell.Utf8(v) => v
    case Cell.Decimal(_, scale, v) => java.math.BigDecimal.valueOf(v, scale).toPlainString
    case Cell.WideDecimal(_, scale, v) => new java.math.BigDecimal(v, scale).toPlainString
    case other => fail(s"unexpected $other")

  protected def check(sql: String): Unit =
    val found = Sql.run(sql, tables) match
      case QueryResult.Rows(rows) => rows.collect().map(_.cells.map(text).mkString("|")).toVector
      case other => fail(s"unexpected $other")
    val wanted = duck(sql)
    wanted.nonEmpty shouldBe true
    found.sorted shouldBe wanted.sorted
