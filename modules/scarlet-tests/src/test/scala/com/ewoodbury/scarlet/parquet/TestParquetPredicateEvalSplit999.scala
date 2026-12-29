package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 999: ParquetPredicateEval split into ParquetCodedEval, ParquetOrderedBounds and
 * ParquetScalarCompare. Pinned DuckDB differential test: DuckDB writes one Parquet file, then
 * Scarlet reads it through `ParquetReader.source` (the predicate-pushdown scan) and DuckDB reads
 * the same file with `read_parquet`; the `WHERE` forms exercise the coded dictionary evaluator,
 * the int/long range scans, and the compiled scalar evaluator, with no behavior change expected.
 */
final class TestParquetPredicateEvalSplit999
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("big", ColumnKind.Int64),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("score", ColumnKind.Float64),
  )

  private def fixture(path: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val _ = statement.execute(
          s"""COPY (
             |  SELECT CAST(i AS INT) AS id, CAST(i * 1000 AS BIGINT) AS big,
             |         CASE i WHEN 1 THEN 'alpha' WHEN 2 THEN 'beta' WHEN 3 THEN 'gamma'
             |                  WHEN 4 THEN 'delta' WHEN 5 THEN 'epsilon' ELSE 'zeta' END AS name, CAST(i AS DOUBLE) * 1.5 AS score
             |  FROM generate_series(1, 6) t(i)
             |) TO '${path}' (FORMAT PARQUET, COMPRESSION 'snappy')""".stripMargin,
        )
      finally statement.close()
    finally connection.close()

  private def duckIds(sql: String): List[Int] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val result = statement.executeQuery(sql)
        try
          def loop(acc: List[Int]): List[Int] =
            if result.next() then loop(result.getInt(1) :: acc) else acc
          loop(List.empty).reverse
        finally result.close()
      finally statement.close()
    finally connection.close()

  private def scarletIds(sql: String, path: Path): List[Int] =
    val source = Dataset.fromSource(ParquetReader.source(path, schema))
    Sql.run(sql, Map("t" -> source)) match
      case QueryResult.Rows(rows) =>
        rows.collect().toList.flatMap { row =>
          row.cells.headOption.collect { case Cell.Int32(v) => v }
        }
      case other => fail(s"expected rows, got $other")

  private def agree(sql: String, path: Path): Unit =
    val duckSql = sql.replace(" FROM t", s" FROM read_parquet('${path.toString}')")
    scarletIds(sql, path) shouldBe duckIds(duckSql)

  "pushed predicates" should "agree with DuckDB on a DuckDB-written Parquet file" in {
    val dir = Files.createTempDirectory("scarlet-999")
    val path = dir.resolve("data.parquet")
    try
      fixture(path.toString)
      agree("SELECT id FROM t WHERE id >= 2 AND id <= 4 ORDER BY id", path)
      agree("SELECT id FROM t WHERE id > 4 ORDER BY id", path)
      agree("SELECT id FROM t WHERE big > 3000 ORDER BY id", path)
      agree("SELECT id FROM t WHERE big >= 2000 AND big < 5000 ORDER BY id", path)
      agree("SELECT id FROM t WHERE name LIKE '%a%' ORDER BY id", path)
      agree("SELECT id FROM t WHERE name = 'gamma' ORDER BY id", path)
      agree("SELECT id FROM t WHERE score > 3.0 ORDER BY id", path)
      agree("SELECT id FROM t WHERE id > 1 AND score < 7.5 ORDER BY id", path)
      agree("SELECT id FROM t WHERE id IS NOT NULL ORDER BY id", path)
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)
  }
