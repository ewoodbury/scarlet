package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Assignment 1126: DuckDB-written string columns with dictionary and plain encodings, empty
 * strings, a value over 64 KB, non-ASCII text and `NULL`s across three row groups, read back
 * through `ParquetReader`. DuckDB's writer emits `PLAIN_DICTIONARY` for the low-cardinality prefix
 * and `PLAIN` for the unique-key tail (and for the long value), so both encodings are exercised in
 * one file. Values, the row count and a `LENGTH` sum are compared against DuckDB reading the same
 * file.
 */
final class TestParquetDuckDbStringEncodings1126
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("score", ColumnKind.Float64),
  )

  private def expectedName(i: Int): String =
    if i == 5999 then "x" * 70000
    else if i < 2000 && i % 100 == 0 then ""
    else if i < 2000 && i % 3 == 0 then "éclair"
    else if i < 2000 then s"cat-${i % 3}"
    else s"key-$i"

  private def expectedScore(i: Int): Option[Double] =
    if i % 1000 == 0 then None else Some(i * 0.5)

  private def expected: Vector[Vector[Cell]] =
    (0 until 6000).toVector.map { i =>
      Vector(
        Cell.Int32(i),
        Cell.Utf8(expectedName(i)),
        expectedScore(i).fold(Cell.Null: Cell)(Cell.Float64.apply),
      )
    }

  private def withDuckDb(f: Path => Unit): Unit =
    val file = Files.createTempFile("parquet-1126", ".parquet")
    try f(file)
    finally Files.deleteIfExists(file)

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      val _ = statement.execute(sql)
    finally connection.close()

  private def duckScalar(sql: String): Long =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      val rs = statement.executeQuery(sql)
      if rs.next() then rs.getLong(1) else throw new IllegalStateException("no rows")
    finally connection.close()

  private def writeFixture(path: Path): Unit =
    duckExecute(
      s"""COPY (
         |  SELECT CAST(i AS INT) AS id,
         |         CASE
         |           WHEN i = 5999 THEN repeat('x', 70000)
         |           WHEN i < 2000 AND i % 100 = 0 THEN ''
         |           WHEN i < 2000 AND i % 3 = 0 THEN 'éclair'
         |           WHEN i < 2000 THEN 'cat-' || CAST(i % 3 AS VARCHAR)
         |           ELSE 'key-' || CAST(i AS VARCHAR)
         |         END AS name,
         |         CASE WHEN i % 1000 = 0 THEN NULL::DOUBLE ELSE CAST(i AS DOUBLE) * 0.5 END AS score
         |  FROM range(6000) t(i)
         |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 2048)""".stripMargin,
    )

  private def cellsOf(collection: Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  "a DuckDB-written string file" should "read back every value cell for cell" in {
    withDuckDb { path =>
      writeFixture(path)
      cellsOf(ParquetReader.read(path, schema)) shouldBe expected
    }
  }

  it should "keep the same row count in batches" in {
    withDuckDb { path =>
      writeFixture(path)
      val iterator = ParquetReader.batches(path, schema)
      try
        val batches = iterator.toList
        batches.size shouldBe 3
        batches.flatMap(batch => cellsOf(Dataset.fromColumns(batch))) shouldBe expected
      finally iterator.close()
    }
  }

  it should "match DuckDB's row count and length sum" in {
    withDuckDb { path =>
      writeFixture(path)
      duckScalar(s"SELECT count(*) FROM read_parquet('${path.toString}')") shouldBe 6000L
      val lengthSum =
        expected.map { case Vector(_, Cell.Utf8(text), _) => text.length; case _ => 0 }.sum.toLong
      duckScalar(
        s"SELECT sum(length(name)) FROM read_parquet('${path.toString}')",
      ) shouldBe lengthSum
    }
  }

  it should "use both dictionary and plain encodings" in {
    withDuckDb { path =>
      writeFixture(path)
      duckScalar(
        s"SELECT num_row_groups FROM parquet_file_metadata('${path.toString}')",
      ) shouldBe 3L
      def loop(rs: java.sql.ResultSet, seen: Set[String]): Set[String] =
        if rs.next() then loop(rs, seen + rs.getString(1)) else seen
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val statement = connection.createStatement()
        val rs = statement.executeQuery(
          s"SELECT DISTINCT encodings FROM parquet_metadata('${path.toString}')",
        )
        val found = loop(rs, Set.empty)
        found should contain("PLAIN_DICTIONARY")
        found should contain("PLAIN")
      finally connection.close()
    }
  }
