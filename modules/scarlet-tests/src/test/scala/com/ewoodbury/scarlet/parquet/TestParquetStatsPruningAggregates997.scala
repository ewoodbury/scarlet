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
 * Parquet statistics pruning and footer aggregates against the DuckDB oracle: a DuckDB-written
 * file with several row groups, all-NULL columns and row groups, negative integers, empty and
 * Unicode strings, and floating-point values. Footer aggregates (`count`, `min`, `max`) and pushed
 * predicates (equality, ranges, AND/OR, NOT, IS NULL / IS NOT NULL, BETWEEN) run through
 * [[Sql.run]] over [[ParquetReader.source]], and the pinned results are DuckDB's own answers on
 * the same file. Single `min`/`max` of a string column is refused by name in `SqlGroup`.
 */
final class TestParquetStatsPruningAggregates997
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(
    ColumnField("k", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
    ColumnField("s", ColumnKind.Utf8),
    ColumnField("f", ColumnKind.Float64),
  )

  private val data = """SELECT * FROM (VALUES
    (CAST(-5 AS INT), CAST(NULL AS INT), CAST('' AS VARCHAR), CAST(1.5 AS DOUBLE)),
    (CAST(-3 AS INT), CAST(10 AS INT), CAST('é' AS VARCHAR), CAST(NULL AS DOUBLE)),
    (CAST(0 AS INT), CAST(NULL AS INT), CAST('a' AS VARCHAR), CAST(-2.25 AS DOUBLE)),
    (CAST(2 AS INT), CAST(30 AS INT), CAST(NULL AS VARCHAR), CAST(0.0 AS DOUBLE)),
    (CAST(4 AS INT), CAST(NULL AS INT), CAST('b' AS VARCHAR), CAST(2.0 AS DOUBLE)),
    (CAST(5 AS INT), CAST(NULL AS INT), CAST('éclair' AS VARCHAR), CAST(NULL AS DOUBLE)),
    (CAST(6 AS INT), CAST(NULL AS INT), CAST('zz' AS VARCHAR), CAST(3.5 AS DOUBLE)),
    (CAST(7 AS INT), CAST(NULL AS INT), CAST('' AS VARCHAR), CAST(-1.0 AS DOUBLE)),
    (CAST(8 AS INT), CAST(40 AS INT), CAST('A' AS VARCHAR), CAST(4.25 AS DOUBLE)),
    (CAST(9 AS INT), CAST(NULL AS INT), CAST('a' AS VARCHAR), CAST(NULL AS DOUBLE)),
    (CAST(10 AS INT), CAST(50 AS INT), CAST('z' AS VARCHAR), CAST(5.5 AS DOUBLE)),
    (CAST(11 AS INT), CAST(20 AS INT), CAST(NULL AS VARCHAR), CAST(6.5 AS DOUBLE))
  ) t(k, v, s, f)"""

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
              val row = Vector.tabulate(cols) { i =>
                val value = rs.getObject(i + 1)
                if rs.wasNull() then Cell.Null
                else
                  value match
                    case v: java.lang.Integer => Cell.Int32(v.intValue())
                    case v: java.lang.Long => Cell.Int64(v.longValue())
                    case v: java.lang.Double => Cell.Float64(v.doubleValue())
                    case _ => Cell.Utf8(rs.getString(i + 1))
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

  /** A scalar aggregate as an optional long; `min`/`max` of an integer column use this path. */
  private def scalarLong(path: Path, sql: String): Option[Long] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
      case QueryResult.Value(result, _) => result
      case other => fail(s"expected a scalar for $sql, found $other")

  private def refused(path: Path, sql: String, node: String): Unit =
    val thrown = intercept[IllegalArgumentException](rowsOf(path, sql))
    thrown.getMessage should include(node)

  private def ks(values: Int*): List[Vector[Cell]] =
    values.map(k => Vector(Cell.Int32(k))).toList

  private def withFile(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-997")
    val path = dir.resolve("data.parquet")
    try
      duckExecute(
        s"""COPY ($data) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 4)""",
      )
      body(path)
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)

  "footer counts" should "answer from the file statistics" in {
    withFile { path =>
      scalarLong(path, "select count(*) from t") shouldBe Some(12)
      scalarLong(path, "select count(v) from t") shouldBe Some(5)
      scalarLong(path, "select count(k) from t") shouldBe Some(12)
      scalarLong(path, "select count(s) from t") shouldBe Some(10)
      scalarLong(path, "select count(f) from t") shouldBe Some(9)
    }
  }

  "footer min and max" should "fold the row-group statistics" in {
    withFile { path =>
      rowsOf(path, "select min(k), max(k) from t") shouldBe
        List(Vector(Cell.Int32(-5), Cell.Int32(11)))
      rowsOf(path, "select min(v), max(v) from t") shouldBe
        List(Vector(Cell.Int32(10), Cell.Int32(50)))
      rowsOf(path, "select min(s), max(s) from t") shouldBe
        List(Vector(Cell.Utf8(""), Cell.Utf8("éclair")))
      rowsOf(path, "select min(f), max(f) from t") shouldBe
        List(Vector(Cell.Float64(-2.25), Cell.Float64(6.5)))
      scalarLong(path, "select max(k) from t") shouldBe Some(11)
      scalarLong(path, "select min(k) from t where k > 100") shouldBe Option.empty[Long]
      scalarLong(path, "select count(*) from t where k > 100") shouldBe Some(0)
    }
  }

  "single min and max of a string column" should "be refused by name" in {
    // DuckDB returns 'éclair' / '' (and NULL on an empty file). The single-aggregate path is
    // SqlGroup, which the lead owns; the paired form above is answered from the footer.
    // Recorded in Results.
    withFile { path =>
      refused(path, "select max(s) from t", "max of Utf8 is not supported")
      refused(path, "select min(s) from t", "min of Utf8 is not supported")
    }
  }

  "pushed predicates" should "prune without dropping a matching row" in {
    withFile { path =>
      val cases = Vector(
        ("select k from t where k > 5 order by k", ks(6, 7, 8, 9, 10, 11)),
        ("select k from t where k = 0 order by k", ks(0)),
        ("select k from t where v is null order by k", ks(-5, 0, 4, 5, 6, 7, 9)),
        ("select k from t where v is not null order by k", ks(-3, 2, 8, 10, 11)),
        ("select k from t where s = 'a' order by k", ks(0, 9)),
        ("select k from t where k < 0 and v is not null order by k", ks(-3)),
        ("select k from t where k > 5 or k < -3 order by k", ks(-5, 6, 7, 8, 9, 10, 11)),
        ("select k from t where not (k > 5) order by k", ks(-5, -3, 0, 2, 4, 5)),
        ("select k from t where k <> 5 order by k", ks(-5, -3, 0, 2, 4, 6, 7, 8, 9, 10, 11)),
        ("select k from t where f > 2.0 order by k", ks(6, 8, 10, 11)),
        ("select k from t where v between 15 and 45 order by k", ks(2, 8, 11)),
        ("select k from t where v = 10 order by k", ks(-3)),
        ("select k from t where k >= 10 and k <= 11 order by k", ks(10, 11)),
        (
          "select s from t where s > 'a' order by s",
          List(
            Vector(Cell.Utf8("b")),
            Vector(Cell.Utf8("z")),
            Vector(Cell.Utf8("zz")),
            Vector(Cell.Utf8("é")),
            Vector(Cell.Utf8("éclair")),
          ),
        ),
        (
          "select s from t where s < 'b' order by s",
          List(
            Vector(Cell.Utf8("")),
            Vector(Cell.Utf8("")),
            Vector(Cell.Utf8("A")),
            Vector(Cell.Utf8("a")),
            Vector(Cell.Utf8("a")),
          ),
        ),
      )
      for (sql, expected) <- cases do
        rowsOf(path, sql) shouldBe expected
        duckQuery(path, sql) shouldBe expected
      rowsOf(path, "select k, v, s, f from t where k = 6") shouldBe
        List(Vector(Cell.Int32(6), Cell.Null, Cell.Utf8("zz"), Cell.Float64(3.5)))
    }
  }

  "an empty file" should "answer counts and extrema with no rows" in {
    val dir = Files.createTempDirectory("scarlet-parquet-997-empty")
    val path = dir.resolve("empty.parquet")
    try
      duckExecute(
        s"""COPY (SELECT CAST(NULL AS INT) AS k, CAST(NULL AS INT) AS v, CAST(NULL AS VARCHAR) AS s,
           |CAST(NULL AS DOUBLE) AS f WHERE false) TO '${path.toString}'
           |(FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 4)""".stripMargin,
      )
      scalarLong(path, "select count(*) from t") shouldBe Some(0)
      scalarLong(path, "select count(v) from t") shouldBe Some(0)
      scalarLong(path, "select min(k) from t") shouldBe Option.empty[Long]
      rowsOf(path, "select k from t order by k") shouldBe List.empty[Vector[Cell]]
      refused(path, "select max(s) from t", "max of Utf8 is not supported")
      refused(path, "select min(s) from t", "min of Utf8 is not supported")
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)
  }
