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
 * Assignment 1204: DuckDB-written Parquet row groups of 4,095, 4,096, 4,097 and 8,193 rows — the
 * sizes either side of the 4,096-row data-page chunk boundary — with and without dictionaries
 * (`DICTIONARY_SIZE_LIMIT`), and NULLs confined to the first or last chunk. Scans, filters,
 * `GROUP BY` and `COUNT(DISTINCT)` are compared with DuckDB reading the same file. No divergence
 * was found; `TestParquetChunkDecode` covers multi-chunk decode over Scarlet-written files.
 */
final class TestParquetDuckDbChunkBoundaries1204
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("k", ColumnKind.Int32),
    ColumnField("s", ColumnKind.Utf8),
    ColumnField("v", ColumnKind.Int32),
  )

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try statement.execute(sql)
      finally statement.close()
    finally connection.close()

  /** DuckDB's answer on the same file, as cells, in result order. */
  private def duckQuery(path: Path, sql: String): List[Vector[Cell]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val rs = statement.executeQuery(
          sql.replace("from t", s"from read_parquet('${path.toString}')"),
        )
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
                    case _ => Cell.Utf8(rs.getString(i + 1))
              }
              loop(row :: acc)
            else acc
          loop(List.empty).reverse
        finally rs.close()
      finally statement.close()
    finally connection.close()

  private def answers(path: Path, sql: String): List[Vector[Cell]] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case QueryResult.Value(Some(value), _) => List(Vector(Cell.Int64(value)))
      case QueryResult.Value(None, _) => List(Vector(Cell.Null))

  private def check(path: Path, sql: String): Unit =
    answers(path, sql) shouldBe duckQuery(path, sql)

  private def withFile(
      n: Int,
      dict: Boolean,
      nullWhere: String,
  )(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-1204")
    val path = dir.resolve("data.parquet")
    try
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INT) AS id, CAST(i % 7 AS INT) AS k,
           |         ('g' || CAST(i % 3 AS VARCHAR)) AS s,
           |         CASE WHEN $nullWhere THEN NULL ELSE CAST(i * 2 AS INT) END AS v
           |  FROM range($n) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, ROW_GROUP_SIZE $n, DICTIONARY_SIZE_LIMIT ${
            if dict then 10000000 else 0
          })""".stripMargin,
      )
      body(path)
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)

  private def boundaryChecks(path: Path, n: Int): Unit =
    check(path, "select id, k, s, v from t order by id limit 3")
    check(path, s"select id, k, s, v from t where id = ${n - 1}")
    check(path, "select id, v from t where v is null order by id limit 3")
    check(path, "select k, count(*) from t group by k order by k")
    check(path, "select count(distinct k), count(distinct s), count(*) from t")
    check(path, "select min(v), max(v), min(id), max(id) from t")
    check(path, "select min(k), max(k) from t where id >= 4095 and id <= 4097")

  "row groups just below the chunk boundary" should "agree with DuckDB" in {
    withFile(4095, dict = true, "i < 4096") { path =>
      check(path, "select id, k, s, v from t order by id")
      boundaryChecks(path, 4095)
    }
  }

  "row groups exactly at the chunk boundary" should "agree with DuckDB" in {
    withFile(4096, dict = false, "i < 4096") { path =>
      boundaryChecks(path, 4096)
    }
  }

  "row groups just above the chunk boundary" should "agree with DuckDB" in {
    withFile(4097, dict = true, "i >= 4096") { path =>
      check(path, "select id, k, s, v from t where id = 4095")
      check(path, "select id, k, s, v from t where id = 4096")
      boundaryChecks(path, 4097)
    }
  }

  "row groups spanning two chunks" should "agree with DuckDB" in {
    withFile(8193, dict = false, "i >= 8192") { path =>
      check(path, "select id, k, s, v from t where id = 4095")
      check(path, "select id, k, s, v from t where id = 4096")
      check(path, "select id, k, s, v from t where id = 8192")
      boundaryChecks(path, 8193)
    }
    withFile(8193, dict = true, "i >= 4096 and i < 8192") { path =>
      boundaryChecks(path, 8193)
    }
  }
