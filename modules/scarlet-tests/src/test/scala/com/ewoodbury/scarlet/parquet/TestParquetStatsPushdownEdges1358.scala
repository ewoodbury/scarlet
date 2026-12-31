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
 * Assignment 1358: row-group statistics pushdown at the bounds. One DuckDB-written file with five
 * row groups of 2048 rows: group 2 is all NULL in `i` and `d`, group 1 carries NaN and infinities
 * in `d`, `s` bands share the prefixes `'ab'`, `'abc'`, `'abd'`, and the `dec` and `dt` bounds sit
 * exactly on the filter literals. Every predicate runs through [[Sql.run]] over
 * [[ParquetReader.source]] and is checked against DuckDB's own `read_parquet` answer on the same
 * file. DuckDB's COPY has no statistics-disable option ("Unrecognized option statistics"), so the
 * no-statistics file the assignment asked for is not written; the statistic-present file covers
 * the pruning edges. Mismatches are recorded as `pending` with DuckDB's answer; main code is
 * untouched.
 */
final class TestParquetStatsPushdownEdges1358
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema: Vector[ColumnField] = Vector(
    ColumnField("i", ColumnKind.Int32),
    ColumnField("d", ColumnKind.Float64),
    ColumnField("s", ColumnKind.Utf8),
    ColumnField("dec", ColumnKind.Decimal(18, 3)),
    ColumnField("dt", ColumnKind.Date),
  )

  private val rows = 10240
  private val groupSize = 2048

  private def writeSql(path: Path): String =
    s"""COPY (
       |  SELECT
       |    CASE WHEN i // $groupSize = 2 THEN NULL
       |         ELSE CAST((i // $groupSize) * 10000 + (i % $groupSize) AS INT) END AS i,
       |    CASE WHEN i // $groupSize = 0 THEN 1.0 + (i % $groupSize) / 1000.0
       |         WHEN i // $groupSize = 1 THEN CASE (i % 4)
       |              WHEN 0 THEN 'NaN'::DOUBLE
       |              WHEN 1 THEN 'Infinity'::DOUBLE
       |              WHEN 2 THEN '-Infinity'::DOUBLE
       |              ELSE 0.5 END
       |         WHEN i // $groupSize = 2 THEN NULL
       |         WHEN i // $groupSize = 3 THEN 5.0 + (i % $groupSize) / 1000.0
       |         ELSE 9.0 + (i % $groupSize) / 1000.0 END AS d,
       |    CASE (i // $groupSize) WHEN 0 THEN 'ab' WHEN 1 THEN 'abc' WHEN 2 THEN 'abd'
       |         WHEN 3 THEN 'abe' ELSE 'abf' END AS s,
       |    CAST(CAST(((i // $groupSize) * 5 + 1) * 1000 + (i % $groupSize) AS DECIMAL(18, 3))
       * CAST('0.001' AS DECIMAL(18, 3)) AS DECIMAL(18, 3)) AS dec,
       |    CAST('2024-01-01' AS DATE) + CAST((i // $groupSize) * 10 + (i % 10) AS INTEGER) AS dt
       |  FROM range($rows) t(i)
       |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE $groupSize)""".stripMargin

  private def withFile(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-stats-pushdown-edges")
    val file = dir.resolve("data.parquet")
    try
      duckExecute(writeSql(file))
      withQuery(
        s"SELECT num_row_groups::BIGINT AS n FROM parquet_file_metadata('${file.toString}')",
      ) shouldBe Vector(Vector(Some("5")))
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

  "fixture bounds" should "sit exactly on the filter literals" in {
    withFile { path =>
      agreeCount(path, "i = 2047") shouldBe 1L
      agreeCount(path, "i = 10000") shouldBe 1L
      agreeCount(path, "dec = 1.000") shouldBe 1L
      agreeCount(path, "dec = 6.000") shouldBe 1L
      agreeCount(path, "dec = 3.047") shouldBe 1L
      agreeCount(path, "dt = date '2024-01-11'") shouldBe 205L
      agreeCount(path, "d = 1.0") shouldBe 1L
    }
  }

  "int filters" should "agree at and around the row-group bounds" in {
    withFile { path =>
      agreeCount(path, "i = 10000") shouldBe 1L
      agreeCount(path, "i < 10000") shouldBe 2048L
      agreeCount(path, "i <= 2047") shouldBe 2048L
      agreeCount(path, "i > 32047") shouldBe 2048L
      agreeCount(path, "i >= 32047") shouldBe 2049L
      agreeCount(path, "i between 2047 and 10000") shouldBe 2L
      agreeCount(path, "i in (2047, 10000, 40000)") shouldBe 3L
      agreeCount(path, "i <> 10000") shouldBe 8191L
      agreeCount(path, "i is null") shouldBe 2048L
      agreeCount(path, "i is not null") shouldBe 8192L
      agreeCount(path, "i < 0") shouldBe 0L
      agreeCount(path, "i > 42047") shouldBe 0L
    }
  }

  "double filters" should "agree at and around the row-group bounds" in {
    withFile { path =>
      agreeCount(path, "d = 1.0") shouldBe 1L
      agreeCount(path, "d < 1.5") shouldBe 1524L
      agreeCount(path, "d <= 1.0") shouldBe 1025L
      agreeCount(path, "d between 1.0 and 5.0") shouldBe 2049L
      agreeCount(path, "d in (1.0, 5.0, 9.0)") shouldBe 3L
      agreeCount(path, "d <> 1.0") shouldBe 8191L
      agreeCount(path, "d is null") shouldBe 2048L
      agreeCount(path, "d is not null") shouldBe 8192L
      agreeCount(path, "d = 0.5") shouldBe 512L
      agreeCount(path, "d < 0.0") shouldBe 512L
    }
  }

  it should "agree on d > 8.0 and d >= 9.0" in {
    // Finding (1358): same NaN-ordering mismatch as `d > 100` below; DuckDB answers 3072
    // (the 2048 rows of group 4 plus the 512 +Infinity and 512 NaN rows), Scarlet answers
    // 2560. The `d between 1.0 and 5.0` case above agrees because NaN is excluded from
    // both bounds there.
    pending
    withFile { path =>
      agreeCount(path, "d > 8.0") shouldBe 3072L
      agreeCount(path, "d >= 9.0") shouldBe 3072L
    }
  }

  it should "agree on d > 100" in {
    // Finding (1358): DuckDB counts NaN as greater than any number, so `d > 100` matches the
    // 512 +Infinity rows plus the 512 NaN rows (1024); Scarlet answers 512. The `d < 0.0`
    // case above (-Infinity only) agrees.
    pending
    withFile { path => agreeCount(path, "d > 100") shouldBe 1024L }
  }

  "varchar filters" should "agree on shared prefixes" in {
    withFile { path =>
      agreeCount(path, "s = 'abc'") shouldBe 2048L
      agreeCount(path, "s < 'abc'") shouldBe 2048L
      agreeCount(path, "s <= 'abc'") shouldBe 4096L
      agreeCount(path, "s > 'abc'") shouldBe 6144L
      agreeCount(path, "s >= 'abd'") shouldBe 6144L
      agreeCount(path, "s between 'ab' and 'abc'") shouldBe 4096L
      agreeCount(path, "s in ('abc', 'abd')") shouldBe 4096L
      agreeCount(path, "s <> 'abc'") shouldBe 8192L
      agreeCount(path, "s is null") shouldBe 0L
      agreeCount(path, "s is not null") shouldBe 10240L
    }
  }

  "decimal filters" should "agree at and around the row-group bounds" in {
    withFile { path =>
      agreeCount(path, "dec = 1.000") shouldBe 1L
      agreeCount(path, "dec < 1.001") shouldBe 1L
      agreeCount(path, "dec <= 1.000") shouldBe 1L
      agreeCount(path, "dec > 23.046") shouldBe 1L
      agreeCount(path, "dec >= 23.047") shouldBe 1L
      agreeCount(path, "dec between 3.047 and 6.000") shouldBe 2L
      agreeCount(path, "dec in (1.000, 6.000, 21.000)") shouldBe 3L
      agreeCount(path, "dec <> 1.000") shouldBe 10239L
      agreeCount(path, "dec > 23.047") shouldBe 0L
      agreeCount(path, "dec < 1.000") shouldBe 0L
    }
  }

  "date filters" should "agree at and around the row-group bounds" in {
    withFile { path =>
      agreeCount(path, "dt = date '2024-01-11'") shouldBe 205L
      agreeCount(path, "dt < date '2024-01-11'") shouldBe 2048L
      agreeCount(path, "dt <= date '2024-01-10'") shouldBe 2048L
      agreeCount(path, "dt > date '2024-02-19'") shouldBe 0L
      agreeCount(path, "dt >= date '2024-02-19'") shouldBe 205L
      agreeCount(path, "dt between date '2024-01-10' and date '2024-01-11'") shouldBe 409L
      agreeCount(
        path,
        "dt in (date '2024-01-01', date '2024-01-10', date '2024-01-11')",
      ) shouldBe 614L
      agreeCount(path, "dt <> date '2024-01-11'") shouldBe 10035L
      agreeCount(path, "dt < date '2024-01-01'") shouldBe 0L
    }
  }

  "combined filters" should "agree across row groups" in {
    withFile { path =>
      agreeCount(path, "i is null and d is null") shouldBe 2048L
      agreeCount(path, "i between 2047 and 10000 and d < 1.5") shouldBe 0L
      agreeCount(path, "i is not null and d is not null") shouldBe 8192L
    }
  }

  it should "agree on s = 'abc' and d > 100" in {
    // Finding (1358): same NaN-ordering mismatch as `d > 100` above; DuckDB answers 1024
    // (the +Infinity and NaN rows of group 1), Scarlet answers 512.
    pending
    withFile { path => agreeCount(path, "s = 'abc' and d > 100") shouldBe 1024L }
  }

  "row-level reads" should "return the bound rows" in {
    withFile { path =>
      scarletRows(path, "select i, s from t where i = 10000") shouldBe
        Vector(Vector(Cell.Int32(10000), Cell.Utf8("abc")))
      scarletRows(path, "select i, dec from t where dec = 1.000") shouldBe
        Vector(Vector(Cell.Int32(0), Cell.Decimal(18, 3, 1000L)))
      scarletRows(
        path,
        "select i, dt from t where dt = date '2024-01-11' order by i limit 2",
      ) shouldBe
        Vector(
          Vector(Cell.Int32(10002), Cell.Date(19733)),
          Vector(Cell.Int32(10012), Cell.Date(19733)),
        )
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
