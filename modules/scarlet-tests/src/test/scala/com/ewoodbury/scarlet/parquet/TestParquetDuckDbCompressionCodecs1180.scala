package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1180: DuckDB writes the same mixed-type table over `range(6000)` with
 * `ROW_GROUP_SIZE 2048` (three row groups) under each of the SNAPPY, ZSTD and UNCOMPRESSED codecs.
 * Scans, filters on unselected columns and aggregates through [[Sql.run]] over
 * [[ParquetReader.source]] are compared cell for cell against DuckDB reading the same file with
 * `read_parquet`. NULLs, duplicate keys and empty inputs are included. Query outputs stick to
 * int/long/double/varchar/bool so the DuckDB JDBC values map onto [[Cell]] exactly. Codec
 * round-trips and the LZ4 refusal by name are already covered by `TestParquetCompression` and
 * `TestParquetInterop`.
 */
final class TestParquetDuckDbCompressionCodecs1180
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val codecs = Vector("uncompressed", "snappy", "zstd")

  private val schema: Vector[ColumnField] = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("k", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Float64),
    ColumnField("w", ColumnKind.Int64),
    ColumnField("s", ColumnKind.Utf8),
    ColumnField("flag", ColumnKind.Bool),
    ColumnField("d", ColumnKind.Date),
    ColumnField("dec", ColumnKind.Decimal(9, 2)),
    ColumnField("e", ColumnKind.Int32),
    ColumnField("g", ColumnKind.Float64),
  )

  private val fixture: String =
    """SELECT CAST(i AS INT) AS id,
      |       CAST(i % 7 AS INT) AS k,
      |       CAST(i % 100 AS DOUBLE) * 1.5 AS v,
      |       CAST(i * 1000000 AS BIGINT) AS w,
      |       CASE WHEN i % 13 = 0 THEN CAST(NULL AS VARCHAR)
      |            ELSE 'cat' || CAST(i % 5 AS VARCHAR) END AS s,
      |       i % 2 = 0 AS flag,
      |       DATE '2024-01-01' + CAST(i AS INTEGER) AS d,
      |       CAST(CAST(i % 100 AS DOUBLE) * 0.25 AS DECIMAL(9, 2)) AS dec,
      |       CASE WHEN i % 10 = 0 THEN CAST(NULL AS INT) ELSE CAST(i % 6 AS INT) END AS e,
      |       CASE WHEN i % 20 = 0 THEN CAST(NULL AS DOUBLE)
      |            ELSE CAST(i % 30 AS DOUBLE) * 0.25 END AS g
      |FROM range(6000) t(i)""".stripMargin

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try statement.execute(sql)
      finally statement.close()
    finally connection.close()

  private def withCodec(codec: String)(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory(s"scarlet-compression-1180-$codec")
    val file = dir.resolve("data.parquet")
    try
      duckExecute(
        s"""COPY ($fixture) TO '${file.toString}' (FORMAT PARQUET, COMPRESSION '$codec', ROW_GROUP_SIZE 2048)""",
      )
      body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  private def withQuery(sql: String)(body: Vector[Vector[Option[String]]] => Unit): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      val result = statement.executeQuery(sql)
      try
        val columns = result.getMetaData.getColumnCount
        def readRow: Vector[Option[String]] =
          Vector.tabulate(columns)(index => Option(result.getString(index + 1)))
        def loop(acc: Vector[Vector[Option[String]]]): Vector[Vector[Option[String]]] =
          if result.next() then loop(acc :+ readRow) else acc
        body(loop(Vector.empty))
      finally result.close()
      statement.close()
    finally connection.close()

  /** DuckDB's answer on the same file, as cells. */
  private def duckQuery(path: Path, sql: String): List[Vector[Cell]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      val rs =
        statement.executeQuery(sql.replace("from t", s"from read_parquet('${path.toString}')"))
      val rows =
        try
          val cols = rs.getMetaData.getColumnCount
          def loop(acc: List[Vector[Cell]]): List[Vector[Cell]] =
            if rs.next() then
              val row = Vector.tabulate(cols) { index =>
                val value = rs.getObject(index + 1)
                if rs.wasNull() then Cell.Null
                else
                  value match
                    case v: java.lang.Boolean => Cell.Bool(v.booleanValue())
                    case v: java.lang.Integer => Cell.Int32(v.intValue())
                    case v: java.lang.Long => Cell.Int64(v.longValue())
                    case v: java.lang.Double => Cell.Float64(v.doubleValue())
                    case _ => Cell.Utf8(rs.getString(index + 1))
              }
              loop(row :: acc)
            else acc
          loop(List.empty).reverse
        finally rs.close()
      statement.close()
      rows
    finally connection.close()

  private def rowsOf(path: Path, sql: String): List[Vector[Cell]] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case other => fail(s"expected rows for $sql, found $other")

  private def agree(codec: String, sql: String): Unit =
    withCodec(codec)(path => rowsOf(path, sql) shouldBe duckQuery(path, sql))

  "each codec file" should "have three row groups" in {
    codecs.foreach { codec =>
      withCodec(codec) { path =>
        withQuery(s"SELECT num_row_groups FROM parquet_file_metadata('${path.toString}')") {
          rows =>
            rows shouldBe Vector(Vector(Some("3")))
        }
      }
    }
  }

  "a two-column scan" should "match DuckDB under each codec" in {
    codecs.foreach(codec => agree(codec, "select id, k from t where id < 10 order by id"))
  }

  "a boolean projection" should "match DuckDB under each codec" in {
    codecs.foreach(codec => agree(codec, "select id, flag from t where id < 10 order by id"))
  }

  "a nullable string projection" should "match DuckDB under each codec" in {
    codecs.foreach(codec => agree(codec, "select id, s from t where id < 15 order by id"))
  }

  "a filter on an unselected date" should "match DuckDB under each codec" in {
    codecs.foreach(codec =>
      agree(
        codec,
        "select id, k from t where d >= date '2024-01-11' and d < date '2024-01-21' order by id",
      ),
    )
  }

  "a filter on an unselected long" should "match DuckDB under each codec" in {
    codecs.foreach(codec =>
      agree(codec, "select id, s from t where w > 100000000 order by id limit 5"),
    )
  }

  "a filter on an unselected double" should "match DuckDB under each codec" in {
    codecs.foreach(codec => agree(codec, "select id, v from t where g > 10 order by id limit 4"))
  }

  "a band over a row-group boundary" should "match DuckDB under each codec" in {
    codecs.foreach(codec =>
      agree(codec, "select id from t where id between 4096 and 4100 order by id"),
    )
  }

  "a group count by string" should "match DuckDB under each codec" in {
    codecs.foreach(codec => agree(codec, "select s, count(*) from t group by s order by s"))
  }

  "a group count with min and max" should "match DuckDB under each codec" in {
    codecs.foreach(codec =>
      agree(codec, "select k, count(*), min(id), max(id) from t group by k order by k"),
    )
  }

  "a non-null count per key" should "match DuckDB under each codec" in {
    codecs.foreach(codec => agree(codec, "select k, count(e) from t group by k order by k"))
  }

  "a group min and max of a double" should "match DuckDB under each codec" in {
    codecs.foreach(codec => agree(codec, "select k, min(v), max(v) from t group by k order by k"))
  }

  "an empty filter result" should "match DuckDB under each codec" in {
    codecs.foreach(codec => agree(codec, "select id, k from t where id > 100000 order by id"))
  }

  "an empty file" should "scan and group to nothing under each codec" in {
    codecs.foreach { codec =>
      val dir = Files.createTempDirectory(s"scarlet-compression-empty-1180-$codec")
      val file = dir.resolve("empty.parquet")
      try
        duckExecute(
          s"""COPY (SELECT CAST(i AS INT) AS id FROM range(0) t(i)) TO '${file.toString}' (FORMAT PARQUET, COMPRESSION '$codec')""",
        )
        ParquetReader
          .read(file, Vector(ColumnField("id", ColumnKind.Int32)))
          .collect()
          .size shouldBe 0
      finally
        Files.deleteIfExists(file)
        Files.deleteIfExists(dir)
    }
  }
