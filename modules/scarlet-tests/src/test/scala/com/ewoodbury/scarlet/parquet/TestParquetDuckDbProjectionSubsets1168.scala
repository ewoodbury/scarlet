package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1168: DuckDB writes a 20-column Parquet file over `range(17000)` with
 * `ROW_GROUP_SIZE 2048` (nine row groups: 8 of 2048 and one of 616) and mixed types. About twelve
 * `Sql.run` queries over `ParquetReader.source` select different column subsets and orders, filter
 * on columns not selected, and aggregate; each is compared cell for cell against DuckDB reading
 * the same file with `read_parquet`. Query outputs stick to int/long/double/varchar so the DuckDB
 * JDBC values map onto `Cell` exactly.
 */
final class TestParquetDuckDbProjectionSubsets1168 extends AnyFlatSpec with Matchers:

  private val schema: Vector[ColumnField] = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("k", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Float64),
    ColumnField("w", ColumnKind.Int64),
    ColumnField("s", ColumnKind.Utf8),
    ColumnField("flag", ColumnKind.Bool),
    ColumnField("d", ColumnKind.Date),
    ColumnField("ts", ColumnKind.Timestamp),
    ColumnField("dec", ColumnKind.Decimal(9, 2)),
    ColumnField("f", ColumnKind.Float32),
    ColumnField("a", ColumnKind.Int32),
    ColumnField("b", ColumnKind.Int32),
    ColumnField("c", ColumnKind.Utf8),
    ColumnField("e", ColumnKind.Int32),
    ColumnField("g", ColumnKind.Float64),
    ColumnField("h", ColumnKind.Int64),
    ColumnField("q", ColumnKind.Int32),
    ColumnField("r", ColumnKind.Utf8),
    ColumnField("z", ColumnKind.Int32),
    ColumnField("d2", ColumnKind.Date),
  )

  private def withDuckDb(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-projection-subsets-1168")
    val file = dir.resolve("data.parquet")
    try
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INT) AS id,
           |         CAST(i % 7 AS INT) AS k,
           |         CAST(i % 100 AS DOUBLE) * 1.5 AS v,
           |         CAST(i * 1000000 AS BIGINT) AS w,
           |         'cat' || CAST(i % 5 AS VARCHAR) AS s,
           |         i % 2 = 0 AS flag,
           |         DATE '2024-01-01' + CAST(i AS INTEGER) AS d,
           |         TIMESTAMP '2024-01-01 00:00:00' + i * INTERVAL '1 DAY' AS ts,
           |         CAST(CAST(i % 100 AS DOUBLE) * 0.25 AS DECIMAL(9, 2)) AS dec,
           |         CAST(CAST(i % 10 AS FLOAT) * 0.5 AS FLOAT) AS f,
           |         CAST(i % 3 AS INT) AS a,
           |         CAST(i % 4 AS INT) AS b,
           |         'x' || CAST(i % 11 AS VARCHAR) AS c,
           |         CASE WHEN i % 10 = 0 THEN CAST(NULL AS INT) ELSE CAST(i % 6 AS INT) END AS e,
           |         CASE WHEN i % 20 = 0 THEN CAST(NULL AS DOUBLE) ELSE CAST(i % 30 AS DOUBLE) * 0.25 END AS g,
           |         CAST(i * 7 AS BIGINT) AS h,
           |         CAST(i % 2 AS INT) AS q,
           |         CASE WHEN i % 13 = 0 THEN CAST(NULL AS VARCHAR) ELSE 'n' || CAST(i % 9 AS VARCHAR) END AS r,
           |         CAST(42 - (i % 5) AS INT) AS z,
           |         DATE '2023-06-15' + CAST(i AS INTEGER) AS d2
           |  FROM range(17000) t(i)
           |) TO '${file.toString}' (FORMAT PARQUET, ROW_GROUP_SIZE 2048)""".stripMargin,
      )
      body(file)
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

  private def agree(path: Path, sql: String): Unit =
    rowsOf(path, sql) shouldBe duckQuery(path, sql)

  private def refused(path: Path, sql: String, node: String): Unit =
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema))))
    }
    thrown.getMessage should include(node)

  "the file" should "have nine row groups and 17000 rows" in {
    withDuckDb { path =>
      withQuery(s"SELECT num_row_groups FROM parquet_file_metadata('${path.toString}')") { rows =>
        rows shouldBe Vector(Vector(Some("9")))
      }
      ParquetReader.read(path, schema).collect().size shouldBe 17000
    }
  }

  "a two-column projection" should "match DuckDB" in {
    withDuckDb(path => agree(path, "select id, k from t where id < 10 order by id"))
  }

  "a group count by string" should "match DuckDB" in {
    withDuckDb(path => agree(path, "select s, count(*) from t group by s order by s"))
  }

  "a group count with min and max" should "match DuckDB" in {
    withDuckDb(path =>
      agree(path, "select k, count(*), min(id), max(id) from t group by k order by k"),
    )
  }

  "a filter on an unselected date" should "match DuckDB" in {
    withDuckDb(path =>
      agree(
        path,
        "select id, k from t where d >= date '2024-01-11' and d < date '2024-01-21' order by id",
      ),
    )
  }

  "a filter on an unselected boolean" should "stay refused: DuckDB returns ids 0, 2, 4, 6, 8" in {
    withDuckDb(path =>
      refused(
        path,
        "select id, s from t where flag order by id limit 5",
        "a column is not supported",
      ),
    )
  }

  "a double projection with a key filter" should "match DuckDB" in {
    withDuckDb(path => agree(path, "select v from t where k = 3 order by id limit 4"))
  }

  "a reordered projection" should "match DuckDB" in {
    withDuckDb(path =>
      agree(path, "select w, s, id from t where id between 100 and 103 order by id"),
    )
  }

  "a count per flag over an unselected decimal filter" should "stay refused: DuckDB returns (false, 5100), (true, 4930)" in {
    withDuckDb(path =>
      refused(
        path,
        "select flag, count(*) from t where dec > 10 group by flag order by flag",
        "group key Bool is not supported",
      ),
    )
  }

  "nulls in an unselected-heavy projection" should "match DuckDB" in {
    withDuckDb(path => agree(path, "select id, e from t where e is null order by id limit 5"))
  }

  "a non-null count per key" should "match DuckDB" in {
    withDuckDb(path => agree(path, "select k, count(e) from t group by k order by k"))
  }

  "min and max per string" should "match DuckDB" in {
    withDuckDb(path => agree(path, "select s, min(z), max(z) from t group by s order by s"))
  }

  "a nullable string projection" should "match DuckDB" in {
    withDuckDb(path =>
      agree(path, "select id, r from t where r is not null and id < 15 order by id"),
    )
  }

  "a filter on an unselected timestamp" should "match DuckDB" in {
    withDuckDb(path =>
      agree(path, "select id from t where ts >= timestamp '2024-06-01' order by id limit 3"),
    )
  }

  "a group count over a parity filter" should "match DuckDB" in {
    withDuckDb(path => agree(path, "select c, count(*) from t where q = 1 group by c order by c"))
  }
