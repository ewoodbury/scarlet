package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1198: `count(*)` when no column is read. Ungrouped `count(*)` and grouped `count(*)`
 * with the key selected agree with DuckDB over in-memory tables (0, 3 and 200,000 rows) and over
 * DuckDB-written Parquet with no projected columns. A grouped select that omits the group keys is
 * refused by name in the reserved grouping binder (`SqlGroup`/`SqlParse`, on
 * `fix/lead-launch-answers`); the probes behind this suite found no internal `ScanAlign` error, so
 * those shapes are pinned as refusals rather than fixed here.
 */
final class TestCountNoColumns1198 extends AnyFlatSpec with SqlQueryCheck:

  private def table(n: Int): Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("id", (0 until n).toArray), WideInput.ints("k", Array.fill(n)(1))),
        1,
      ),
    )

  /** Ungrouped scalar `count(*)`, on both execution paths and against DuckDB. */
  private def scalarCount(input: Map[String, Dataset[Row]], expected: Long): Unit =
    val saved = EngineConfig.get
    try
      for columnar <- List(true, false) do
        EngineConfig.set(saved.copy(columnarExecution = columnar))
        Sql.run("select count(*) from t", input) match
          case QueryResult.Value(Some(value), _) => value shouldBe expected
          case other => fail(s"expected a scalar count, found $other")
    finally EngineConfig.set(saved)
    sameRows(
      List(Vector(Cell.Int64(expected))),
      DuckConformance.query("select count(*) from t", input),
    ) shouldBe true

  "ungrouped count(*)" should "agree with DuckDB and read no column" in {
    scalarCount(table(3), 3L)
    scalarCount(table(0), 0L)
  }

  "ungrouped count(*) over 200,000 rows" should "agree with DuckDB" in {
    scalarCount(table(200000), 200000L)
  }

  /** `duckPaths` with rows compared unordered: `rollup` emits the grand total first in DuckDB. */
  private def duckPathsUnordered(sql: String, input: Map[String, Dataset[Row]]): Unit =
    val (columnar, _) = samePaths(sql, input)
    sameRows(
      columnar.sortBy(_.toString),
      DuckConformance.query(sql, input).sortBy(_.toString),
    ) shouldBe true

  "grouped count(*) with the key selected" should "agree with DuckDB" in {
    duckPaths("select k, count(*) from t group by k", table(3))
    duckPaths("select k, count(*) from t group by k", table(0))
    duckPathsUnordered("select k, count(*) from t group by rollup(k)", table(3))
    duckPathsUnordered("select k, count(*) from t group by rollup(k)", table(0))
  }

  "grouped count(*) with the key selected over 200,000 rows" should "agree with DuckDB" in {
    duckPaths("select k, count(*) from t group by k", table(200000))
  }

  "grouped count(*) without the keys" should "be refused by name" in {
    refused("select count(*) from t group by k", "a grouped select lists the keys", table(3))
    refused(
      "select count(*) from t group by rollup(k)",
      "a grouped select lists the keys",
      table(3),
    )
    refused("select count(*) from t group by k, id", "a grouped select lists the keys", table(3))
    refused("select count(*) from t group by ()", "a group needs a column", table(3))
  }

  private val parquetSchema =
    Vector(ColumnField("id", ColumnKind.Int32), ColumnField("k", ColumnKind.Int32))

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try statement.execute(sql)
      finally statement.close()
    finally connection.close()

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
                    case _ => Cell.Null
              }
              loop(row :: acc)
            else acc
          loop(List.empty).reverse
        finally rs.close()
      finally statement.close()
    finally connection.close()

  private def parquetAnswers(path: Path, sql: String): List[Vector[Cell]] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path, parquetSchema)))) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case QueryResult.Value(Some(value), _) => List(Vector(Cell.Int64(value)))
      case QueryResult.Value(None, _) => List(Vector(Cell.Null))

  private def parquetCheck(path: Path, sql: String): Unit =
    parquetAnswers(path, sql) shouldBe duckQuery(path, sql)

  private def parquetRefused(path: Path, sql: String, message: String): Unit =
    val failure = intercept[IllegalArgumentException] { parquetAnswers(path, sql) }
    failure.getMessage should include(message)

  private def withParquet(data: String, rowGroupSize: Int)(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-1198")
    val path = dir.resolve("data.parquet")
    try
      duckExecute(
        s"COPY ($data) TO '${path.toString}' (FORMAT PARQUET, ROW_GROUP_SIZE $rowGroupSize)",
      )
      body(path)
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)

  "count(*) over a Parquet scan with no projected columns" should "agree with DuckDB" in {
    withParquet(
      "SELECT CAST(i AS INT) AS id, 1 AS k FROM range(200000) t(i)",
      50000,
    ) { path =>
      parquetCheck(path, "select count(*) from t")
      parquetCheck(path, "select count(*) from t where id > 100")
      parquetCheck(path, "select count(*) from t where id > 300000")
      parquetCheck(path, "select k, count(*) from t group by k")
      parquetAnswers(path, "select k, count(*) from t group by rollup(k)").sortBy(
        _.toString,
      ) shouldBe duckQuery(
        path,
        "select k, count(*) from t group by rollup(k)",
      ).sortBy(_.toString)
      parquetRefused(
        path,
        "select count(*) from t group by k",
        "a grouped select lists the keys",
      )
    }
  }

  "count(*) over an empty Parquet file" should "agree with DuckDB" in {
    withParquet(
      "SELECT CAST(1 AS INT) AS id, 1 AS k FROM range(0) t(i)",
      5,
    ) { path =>
      parquetCheck(path, "select count(*) from t")
      parquetCheck(path, "select k, count(*) from t group by k")
    }
  }
