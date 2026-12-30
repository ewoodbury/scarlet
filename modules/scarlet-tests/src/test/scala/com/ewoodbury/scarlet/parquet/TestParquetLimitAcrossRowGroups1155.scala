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
 * Assignment 1155: `LIMIT` and `OFFSET` windows over DuckDB-written Parquet files with several row
 * groups. Windows start and end inside a row group, exactly on a row-group boundary, and across
 * several groups; filtered and descending windows use `ORDER BY` for determinism, and every result
 * is compared, in order, with DuckDB reading the same file.
 */
final class TestParquetLimitAcrossRowGroups1155
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
    ColumnField("s", ColumnKind.Utf8),
  )

  private def writeQuery(rows: Int): String =
    s"SELECT CAST(i AS INT) AS id, CAST(i * 10 AS INT) AS v, 'row' || i AS s FROM range($rows) t(i)"

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try statement.execute(sql)
      finally statement.close()
    finally connection.close()

  /** DuckDB's answer on the same file, as cells, in file order. */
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

  private def rowsOf(path: Path, sql: String): List[Vector[Cell]] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case other => fail(s"expected rows for $sql, found $other")

  private def check(path: Path, sql: String): Unit =
    rowsOf(path, sql) shouldBe duckQuery(path, sql)

  private def withFile(rows: Int, rowGroupSize: Int)(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-1155")
    val path = dir.resolve("data.parquet")
    try
      duckExecute(
        s"COPY (${writeQuery(rows)}) TO '${path.toString}' (FORMAT PARQUET, ROW_GROUP_SIZE $rowGroupSize)",
      )
      body(path)
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)

  "LIMIT inside one row group" should "match DuckDB" in {
    withFile(2500, 1000) { path =>
      check(path, "select id, v from t order by id limit 1")
      check(path, "select id, v from t order by id limit 999")
      check(path, "select id, v from t order by id limit 1000")
      check(path, "select id, v from t order by id limit 0")
    }
  }

  "LIMIT and OFFSET across row-group boundaries" should "match DuckDB" in {
    withFile(2500, 1000) { path =>
      check(path, "select id, v from t order by id limit 1001")
      check(path, "select id, v from t order by id limit 2500")
      check(path, "select id, v from t order by id limit 2501")
      check(path, "select id, v from t order by id limit 100 offset 999")
      check(path, "select id, v from t order by id limit 100 offset 1000")
      check(path, "select id, v from t order by id limit 500 offset 1500")
      check(path, "select id, v from t order by id limit 100 offset 1999")
      check(path, "select id, v from t order by id limit 100 offset 2499")
      check(path, "select id, v from t order by id limit 100 offset 2500")
      check(path, "select id, v from t order by id limit 10 offset 5000")
      check(path, "select id, v, s from t order by id limit 10 offset 1990")
    }
  }

  "OFFSET before LIMIT" should "match DuckDB" in {
    withFile(2500, 1000) { path =>
      check(path, "select id, v from t order by id offset 1000 limit 100")
      check(path, "select id, v from t order by id offset 999 limit 100")
    }
  }

  "filtered LIMIT and OFFSET" should "match DuckDB" in {
    withFile(2500, 1000) { path =>
      check(path, "select id, v from t where v > 15000 order by id limit 100")
      check(path, "select id, v from t where v > 15000 order by id limit 100 offset 100")
      check(path, "select id, v from t where v > 15000 order by id limit 50 offset 999")
      check(path, "select id, v from t where id % 7 = 0 order by id limit 50 offset 50")
      check(
        path,
        "select id, v from t where v between 20000 and 21000 order by id limit 5 offset 3",
      )
    }
  }

  "descending LIMIT and OFFSET" should "match DuckDB" in {
    withFile(2500, 1000) { path =>
      check(path, "select id, v from t order by id desc limit 100")
      check(path, "select id, v from t order by id desc limit 100 offset 100")
      check(path, "select id, v from t order by id desc limit 500 offset 2000")
      check(path, "select id, v from t order by id desc limit 1 offset 2499")
    }
  }

  "LIMIT and OFFSET over many small row groups" should "match DuckDB" in {
    withFile(2500, 100) { path =>
      check(path, "select id, v from t order by id limit 3 offset 99")
      check(path, "select id, v from t order by id limit 5 offset 100")
      check(path, "select id, v from t order by id limit 250 offset 1000")
      check(path, "select id, v from t order by id limit 20 offset 2490")
    }
  }

  "LIMIT and OFFSET over one-row row groups" should "match DuckDB" in {
    withFile(500, 1) { path =>
      check(path, "select id, v from t order by id limit 10 offset 499")
      check(path, "select id, v from t order by id limit 1 offset 250")
      check(path, "select id, v from t order by id limit 100 offset 400")
      check(path, "select id, v from t where v > 4000 order by id limit 10 offset 5")
    }
  }
