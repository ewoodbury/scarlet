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
 * Parquet coverage for DuckDB-written columns that fall back from dictionary to plain pages: a
 * high-cardinality string column (`val_<i>`), an int column, and a low-cardinality nullable string
 * column, written with `ROW_GROUP_SIZE 40` so each row group starts dictionary-encoded and falls
 * back as the dictionary grows. Filters, projections, GROUP BY and footer aggregates run through
 * [[Sql.run]] over [[ParquetReader.source]] and are compared against DuckDB's own answers on the
 * same file. NULLs, duplicates (the `g` groups) and an empty result are included; every probe
 * query agreed, so no production code changed.
 */
final class TestParquetDuckDbDictionaryFallback1047
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(
    ColumnField("i", ColumnKind.Int32),
    ColumnField("s", ColumnKind.Utf8),
    ColumnField("n", ColumnKind.Int32),
    ColumnField("g", ColumnKind.Utf8),
  )

  private val data =
    "SELECT CAST(i AS INT) AS i, 'val_' || CAST(i AS VARCHAR) AS s, " +
      "CAST((i * 7) % 1000 AS INT) AS n, " +
      "CASE WHEN i % 7 = 0 THEN CAST(NULL AS VARCHAR) ELSE 'g' || CAST(i % 3 AS VARCHAR) END AS g " +
      "FROM range(0, 240) tbl(i)"

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try statement.execute(sql)
      finally statement.close()
    finally connection.close()

  /** DuckDB's answer on the same file, as cells. */
  private def duckQuery(path: Path, sql: String): List[Vector[Cell]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val rs =
          statement.executeQuery(sql.replace("from t", s"from read_parquet('${path.toString}')"))
        try
          val cols = rs.getMetaData.getColumnCount
          def loop(acc: List[Vector[Cell]]): List[Vector[Cell]] =
            if rs.next() then
              val row = Vector.tabulate(cols) { j =>
                val value = rs.getObject(j + 1)
                if rs.wasNull() then Cell.Null
                else
                  value match
                    case v: java.lang.Integer => Cell.Int32(v.intValue())
                    case v: java.lang.Long => Cell.Int64(v.longValue())
                    case v: java.lang.Double => Cell.Float64(v.doubleValue())
                    case _ => Cell.Utf8(rs.getString(j + 1))
              }
              loop(row :: acc)
            else acc
          loop(List.empty).reverse
        finally rs.close()
      finally statement.close()
    finally connection.close()

  private def rowsOf(path: Path, sql: String): List[Vector[Cell]] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case other => fail(s"expected rows for $sql, found $other")

  /** A scalar aggregate as an optional long. */
  private def scalarLong(path: Path, sql: String): Option[Long] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
      case QueryResult.Value(result, _) => result
      case other => fail(s"expected a scalar for $sql, found $other")

  private def check(path: Path, sql: String): Unit =
    rowsOf(path, sql) shouldBe duckQuery(path, sql)

  private def withFile(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-1047")
    val path = dir.resolve("data.parquet")
    try
      duckExecute(
        s"""COPY ($data) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 40)""",
      )
      body(path)
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)

  "a first-page scan" should "read the dictionary pages" in {
    withFile { path =>
      check(path, "select i, s from t order by i limit 5")
    }
  }

  "a late-row-group scan" should "read the plain pages" in {
    withFile { path =>
      check(path, "select i, s from t where i >= 200 order by i limit 3")
    }
  }

  "footer counts" should "answer from the file statistics" in {
    withFile { path =>
      scalarLong(path, "select count(*) from t") shouldBe Some(240)
      scalarLong(path, "select count(*) from t where g = 'g1'") shouldBe Some(68)
      check(path, "select count(s), count(g) from t")
    }
  }

  "a point lookup on the string column" should "find the row" in {
    withFile { path =>
      check(path, "select s from t where i = 139")
      check(path, "select s from t where s = 'val_139'")
    }
  }

  "a range filter on the string column" should "skip non-matching row groups" in {
    withFile { path =>
      check(path, "select s from t where s > 'val_200' order by s limit 3")
    }
  }

  "group by the low-cardinality column" should "include the NULL group" in {
    withFile { path =>
      check(path, "select g, count(*) from t group by g order by g")
      check(path, "select g, count(*) from t where g is not null group by g order by g")
    }
  }

  "distinct on the low-cardinality column" should "include NULL" in {
    withFile { path =>
      check(path, "select distinct g from t order by g")
    }
  }

  "footer min and max" should "fold the row-group statistics" in {
    withFile { path =>
      check(path, "select min(i), max(i), min(n), max(n) from t")
    }
  }

  "a scalar sum" should "add every row" in {
    withFile { path =>
      scalarLong(path, "select sum(n) from t") shouldBe Some(103760)
    }
  }

  "a range filter on the int column" should "prune without dropping a matching row" in {
    withFile { path =>
      check(path, "select i from t where n > 990 order by i")
    }
  }

  "a modulo filter" should "read the string and int columns together" in {
    withFile { path =>
      check(path, "select s, n from t where i % 10 = 0 order by i limit 4")
    }
  }

  "an is-null filter" should "find the NULL rows" in {
    withFile { path =>
      check(path, "select i from t where g is null order by i limit 3")
    }
  }

  "a lookup past the end" should "publish no rows" in {
    withFile { path =>
      check(path, "select s from t where i = 9999")
    }
  }
