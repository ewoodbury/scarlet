package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager
import java.time.LocalDate

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * DuckDB-written files with several row groups: a `ROW_GROUP_SIZE` fixture with
 * INT32/INT64/DOUBLE/ VARCHAR/DATE columns, a long null run and an all-null row group, read
 * through `ParquetReader.read`, `batches` and the `source` scan path; and a high-cardinality
 * VARCHAR column that forces DuckDB's dictionary to fall back to plain pages mid-column.
 */
class TestParquetDuckDbMultiRowGroup1035 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema: Vector[ColumnField] = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("big", ColumnKind.Int64),
    ColumnField("score", ColumnKind.Float64),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("day", ColumnKind.Date),
  )

  private def expectedRow(i: Int): Vector[Cell] =
    Vector(
      Cell.Int32(i),
      Cell.Int64(i.toLong * 1000000L),
      Cell.Float64(i * 1.25),
      if i % 3 == 0 || i >= 4096 then Cell.Null else Cell.Utf8(s"n$i"),
      if i % 4 == 0 then Cell.Null else Cell.Date(LocalDate.of(2024, 1, 1).toEpochDay.toInt + i),
    )

  "a DuckDB file with three row groups" should "read back cell for cell through every path" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INT) AS id,
           |         (CAST(i AS BIGINT) * 1000000)::BIGINT AS big,
           |         (CAST(i AS DOUBLE) * 1.25) AS score,
           |         CASE WHEN i % 3 = 0 OR i >= 4096 THEN NULL ELSE ('n' || CAST(i AS VARCHAR)) END AS name,
           |         CASE WHEN i % 4 = 0 THEN NULL ELSE DATE '2024-01-01' + CAST(i AS INTEGER) END AS day
           |  FROM range(6000) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 2048)""".stripMargin,
      )
      // Three row groups (2048, 2048, 1904); ROW_GROUP_SIZE below the writer's ~2048-row
      // minimum flush is ignored, so the fixture uses 2048.
      withQuery(
        s"SELECT num_row_groups::BIGINT AS n FROM parquet_file_metadata('${path.toString}')",
      ) { rows =>
        rows shouldBe Vector(Vector(Some("3")))
      }
      val expected = (0 until 6000).map(expectedRow).toVector
      cellsOf(ParquetReader.read(path, schema)) shouldBe expected
      // One batch per row group, in file order.
      val iterator = ParquetReader.batches(path, schema)
      try
        iterator.toList.map(batch => Dataset.fromColumns(batch).collect().size) shouldBe
          List(2048, 2048, 1904)
      finally iterator.close()
      // The scan path through SQL, with a projection and a filter.
      val source = Dataset.fromSource(ParquetReader.source(path, schema))
      Sql.run(
        "select id, name from t where id >= 4096 order by id limit 4",
        Map("t" -> source),
      ) match
        case QueryResult.Rows(result) =>
          result.collect().map(_.cells).toVector shouldBe (4096 until 4100).map { i =>
            Vector(Cell.Int32(i), Cell.Null)
          }.toVector
        case other => fail(s"expected rows, got $other")
    }
  }

  it should "read a VARCHAR column that switches from dictionary to plain mid-file" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INT) AS id,
           |         CASE WHEN i < 5000 THEN ('cat' || CAST(i % 3 AS VARCHAR))
           |              ELSE ('key-' || CAST(i AS VARCHAR)) END AS name
           |  FROM range(20000) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 5000)""".stripMargin,
      )
      /* The low-cardinality first row group is dictionary-encoded; the unique-key groups are
       * plain. */
      withQuery(
        s"""SELECT DISTINCT encodings FROM parquet_metadata('${path.toString}')
           |WHERE path_in_schema = 'name' ORDER BY 1""".stripMargin,
      ) { rows =>
        rows shouldBe Vector(Vector(Some("PLAIN")), Vector(Some("PLAIN_DICTIONARY")))
      }
      val cells = cellsOf(
        ParquetReader.read(
          path,
          Vector(ColumnField("id", ColumnKind.Int32), ColumnField("name", ColumnKind.Utf8)),
        ),
      )
      cells.length shouldBe 20000
      cells.zipWithIndex.foreach { (row, i) =>
        row shouldBe Vector(
          Cell.Int32(i),
          if i < 5000 then Cell.Utf8(s"cat${i % 3}") else Cell.Utf8(s"key-$i"),
        )
      }
    }
  }

  // ----- helpers -----

  private def cellsOf(collection: Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  private def withDuckDb(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-multi-row-group")
    val file = dir.resolve("data.parquet")
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try statement.execute(sql)
      finally statement.close()
    finally connection.close()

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

end TestParquetDuckDbMultiRowGroup1035
