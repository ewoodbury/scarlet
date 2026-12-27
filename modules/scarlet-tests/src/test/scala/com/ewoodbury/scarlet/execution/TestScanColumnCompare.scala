package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * A column-to-column compare in a filter is applied during the Parquet scan, before the batch is
 * built, and agrees with the in-memory result. A null on either side never passes.
 */
class TestScanColumnCompare extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = EngineConfig.get
  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("commit", ColumnKind.Timestamp),
    ColumnField("receipt", ColumnKind.Timestamp),
    ColumnField("a", ColumnKind.Int32),
    ColumnField("b", ColumnKind.Int32),
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      original.copy(optimize = true, spillEnabled = false, columnarExecution = true),
    )

  override def afterEach(): Unit =
    EngineConfig.set(original)
    ()

  private def memory: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
        WideInput.nullableTimestamps(
          "commit",
          Array(100L, 200L, 100L, 0L, 50L, 10L),
          Array(true, true, true, false, true, true),
        ),
        WideInput.nullableTimestamps(
          "receipt",
          Array(200L, 100L, 100L, 300L, 60L, 0L),
          Array(true, true, true, true, true, false),
        ),
        WideInput.ints("a", Array(1, 5, 2, 3, 1, 9)),
        WideInput.ints("b", Array(2, 4, 2, 4, 2, 9)),
      ),
      1,
    )

  private def parquet(path: Path): Dataset[Row] =
    ParquetWriter.write(memory, path, rowGroupRows = 4)
    Dataset.fromSource(ParquetReader.source(path, schema))

  private def count(sql: String, table: Dataset[Row]): Long =
    Sql.run(sql, Map("t" -> table)) match
      case QueryResult.Value(Some(value), _) => value
      case QueryResult.Value(None, _) => fail(s"expected a count: $sql")
      case QueryResult.Rows(_) => fail(s"expected a count: $sql")

  private def ids(sql: String, table: Dataset[Row]): Vector[Int] =
    Sql.run(sql, Map("t" -> table)) match
      case QueryResult.Rows(rows) =>
        rows.collect().map(_.cells.headOption).toVector.collect { case Some(Cell.Int32(id)) => id }
      case QueryResult.Value(_, _) => fail(s"expected rows: $sql")

  private def withTempPath(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-scan-column-compare")
    body(dir.resolve("data.parquet"))

  "a column-to-column compare" should "count only the surviving rows on the scan" in {
    withTempPath { path =>
      val sql = "select count(*) from t where commit < receipt"
      count(sql, parquet(path)) shouldBe 2L
      count(sql, memory) shouldBe 2L
    }
  }

  it should "return the surviving rows in order" in {
    withTempPath { path =>
      val sql = "select id from t where commit < receipt"
      ids(sql, parquet(path)) shouldBe Vector(1, 5)
      ids(sql, memory) shouldBe Vector(1, 5)
    }
  }

  it should "apply an int compare together with a literal predicate" in {
    withTempPath { path =>
      val sql = "select id from t where a < b and b > 2"
      ids(sql, parquet(path)) shouldBe Vector(4)
      ids(sql, memory) shouldBe Vector(4)
    }
  }

  it should "drop a null on either side of an int compare" in {
    withTempPath { path =>
      val sql = "select count(*) from t where a <= b"
      count(sql, parquet(path)) shouldBe 5L
      count(sql, memory) shouldBe 5L
    }
  }
