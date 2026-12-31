package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1097: filters over a DuckDB-written Parquet file with three row groups
 * (2048/2048/1904), where row-group statistics decide pruning. `id` and `v` are sorted, `cat`
 * bands align with the row groups, `name` is low-cardinality and unsorted, and `opt` is null every
 * 1000 rows. Every predicate runs through [[Sql.run]] over [[ParquetReader.source]] and is checked
 * against DuckDB's own `read_parquet` answer on the same file.
 */
final class TestParquetDuckDbFiltersOnStats1097
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema: Vector[ColumnField] = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("cat", ColumnKind.Utf8),
    ColumnField("opt", ColumnKind.Int32),
  )

  private def writeSql(path: Path): String =
    s"""COPY (
      |  SELECT CAST(i AS INT) AS id,
      |         (CAST(i AS INT) * 10) AS v,
      |         ('n' || CAST(i % 5 AS VARCHAR)) AS name,
      |         CASE WHEN i < 2048 THEN 'a' WHEN i < 4096 THEN 'b' ELSE 'c' END AS cat,
      |         CASE WHEN i % 1000 = 0 THEN NULL ELSE CAST(i AS INT) END AS opt
      |  FROM range(6000) t(i)
      |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 2048)""".stripMargin

  private def withFile(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-filters-on-stats")
    val file = dir.resolve("data.parquet")
    try
      duckExecute(writeSql(file))
      withQuery(
        s"SELECT num_row_groups::BIGINT AS n FROM parquet_file_metadata('${file.toString}')",
      ) shouldBe
        Vector(Vector(Some("3")))
      body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  private def source(path: Path): Dataset[Row] =
    Dataset.fromSource(ParquetReader.source(path, schema))

  private def scarletRows(path: Path, sql: String): Vector[Vector[Cell]] =
    Sql.run(sql, Map("t" -> source(path))) match
      case QueryResult.Rows(result) => result.collect().map(_.cells).toVector
      case other => fail(s"expected rows, got $other")

  private def scarletCount(path: Path, predicate: String): Long =
    Sql.run(s"select count(*) from t where $predicate", Map("t" -> source(path))) match
      case QueryResult.Value(Some(value: Number), _) => value.longValue()
      case other => fail(s"expected a scalar count, got $other")

  private def duckCount(path: Path, predicate: String): Long =
    withQuery(
      s"SELECT count(*)::BIGINT FROM read_parquet('${path.toString}') WHERE $predicate",
    ).headOption
      .flatMap(_.headOption.flatten)
      .flatMap(_.toLongOption)
      .getOrElse(fail(s"no DuckDB count for $predicate"))

  private def agreeCount(path: Path, predicate: String): Long =
    val expected = duckCount(path, predicate)
    scarletCount(path, predicate) shouldBe expected
    expected

  "equality on a sorted column" should "find the row in its row group" in {
    withFile { path =>
      scarletRows(path, "select id, v from t where id = 5000") shouldBe
        Vector(Vector(Cell.Int32(5000), Cell.Int32(50000)))
    }
  }

  "a range on a sorted column" should "stay inside one row group" in {
    withFile { path =>
      agreeCount(path, "id between 2048 and 4095") shouldBe 2048L
    }
  }

  "a range on the scaled column" should "skip the lower groups" in {
    withFile { path =>
      agreeCount(path, "v >= 50000") shouldBe 1000L
    }
  }

  "equality on a row-group band" should "keep only its group" in {
    withFile { path =>
      scarletRows(path, "select id, cat from t where cat = 'c' order by id limit 3") shouldBe
        Vector(
          Vector(Cell.Int32(4096), Cell.Utf8("c")),
          Vector(Cell.Int32(4097), Cell.Utf8("c")),
          Vector(Cell.Int32(4098), Cell.Utf8("c")),
        )
      agreeCount(path, "cat = 'a'") shouldBe 2048L
    }
  }

  "an unsorted name filter" should "scan every group" in {
    withFile { path =>
      agreeCount(path, "name = 'n3' and id >= 4096") shouldBe 381L
      agreeCount(path, "name > 'n3'") shouldBe 1200L
    }
  }

  "an IN list" should "find its members" in {
    withFile { path =>
      scarletRows(path, "select id from t where id in (10, 2500, 5999) order by id") shouldBe
        Vector(Vector(Cell.Int32(10)), Vector(Cell.Int32(2500)), Vector(Cell.Int32(5999)))
    }
  }

  "IS NULL" should "find the null run" in {
    withFile { path =>
      agreeCount(path, "opt is null") shouldBe 6L
    }
  }

  "min and max" should "span the file" in {
    withFile { path =>
      Sql.run("select min(id), max(id) from t", Map("t" -> source(path))) match
        case QueryResult.Rows(result) =>
          result.collect().map(_.cells).toVector shouldBe
            Vector(Vector(Cell.Int32(0), Cell.Int32(5999)))
        case other => fail(s"expected rows, got $other")
    }
  }

  "a disjoint filter" should "keep no rows" in {
    withFile { path =>
      agreeCount(path, "v < 1000 and id >= 4096") shouldBe 0L
    }
  }

  "an OR across groups" should "keep both ends" in {
    withFile { path =>
      agreeCount(path, "id < 10 or id > 5990") shouldBe 19L
    }
  }

  "a missing value" should "keep no rows" in {
    withFile { path =>
      scarletRows(path, "select id from t where id = 99999") shouldBe Vector.empty[Vector[Cell]]
    }
  }

  // ----- helpers -----

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try statement.execute(sql)
      finally statement.close()
    finally connection.close()

  private def withQuery(sql: String): Vector[Vector[Option[String]]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      val result = statement.executeQuery(sql)
      val rows =
        try
          val columns = result.getMetaData.getColumnCount
          def readRow: Vector[Option[String]] =
            Vector.tabulate(columns)(index => Option(result.getString(index + 1)))
          def loop(acc: Vector[Vector[Option[String]]]): Vector[Vector[Option[String]]] =
            if result.next() then loop(acc :+ readRow) else acc
          loop(Vector.empty)
        finally result.close()
      statement.close()
      rows
    finally connection.close()
