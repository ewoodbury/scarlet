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
 * Fused folds over a streamed Parquet scan: the group, top, distinct-count, and join-count folds
 * run on the scan's streamed batches (through `Executor.inPieces`) instead of refusing
 * `StreamedPartitions`, and agree with the in-memory staged result.
 */
class TestStreamedFusedFolds extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = EngineConfig.get
  private val schema = Vector(
    ColumnField("k", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
    ColumnField("w", ColumnKind.Int32),
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      original.copy(optimize = true, spillEnabled = false, columnarExecution = true),
    )
    RunColumns.resetFoldedGroupsForTest()
    FusedScanGroup.resetFusedRunsForTest()

  override def afterEach(): Unit =
    EngineConfig.set(original)
    ()

  private val rows = 1000
  private val keys = Array.tabulate(rows)(row => row % 10)
  private val values = Array.tabulate(rows)(row => row)

  private def memory: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", keys),
        WideInput.ints("v", values),
        WideInput.ints("w", values.map(_ * 2)),
      ),
      1,
    )

  private def parquet(path: Path): Dataset[Row] =
    ParquetWriter.write(memory, path, rowGroupRows = 128)
    Dataset.fromSource(ParquetReader.source(path, schema))

  private def cells(result: QueryResult): Vector[Vector[Cell]] = result match
    case QueryResult.Rows(found) => found.collect().map(_.cells).toVector
    case QueryResult.Value(Some(value), _) => Vector(Vector(Cell.Int64(value)))

    case QueryResult.Value(None, _) => Vector(Vector(Cell.Null))
  private def run(sql: String, table: Dataset[Row]): Vector[Vector[Cell]] =
    cells(Sql.run(sql, Map("t" -> table)))

  "a streamed group" should "fold and match the in-memory group" in {
    withTempPath { path =>
      val sql = "select k, sum(v) from t where v >= 0 group by k order by k"
      FusedScanGroup.resetFusedRunsForTest()
      run(sql, parquet(path)) shouldBe run(sql, memory)
      FusedScanGroup.fusedRunsForTest shouldBe 1
    }
  }

  "a streamed top" should "match the in-memory top" in {
    withTempPath { path =>
      val sql = "select k, v from t order by v desc, k limit 5"
      run(sql, parquet(path)) shouldBe run(sql, memory)
    }
  }

  "a streamed distinct count" should "match the in-memory distinct count" in {
    withTempPath { path =>
      run("select count(distinct k) from t", parquet(path)) shouldBe
        run("select count(distinct k) from t", memory)
      run("select count(distinct k) from t where v >= 500", parquet(path)) shouldBe
        run("select count(distinct k) from t where v >= 500", memory)
    }
  }

  "a streamed join count" should "match the in-memory join count" in {
    withTempPath { path =>
      val small = DatasetPlans.ofColumns(
        Vector(WideInput.ints("k", Array(0, 3, 7)), WideInput.ints("w", Array(1, 2, 3))),
        1,
      )
      val sql = "select count(*) from t join u on t.k = u.k"
      val fromParquet = cells(
        Sql.run(sql, Map("t" -> parquet(path), "u" -> small)),
      )
      val fromMemory = cells(Sql.run(sql, Map("t" -> memory, "u" -> small)))
      fromParquet shouldBe fromMemory
    }
  }

  "a streamed narrow chain" should "match the in-memory chain, including an empty result" in {
    withTempPath { path =>
      val sql = "select k, v + 1 as up from t where v >= 990"
      run(sql, parquet(path)) shouldBe run(sql, memory)
      val emptySql = "select k, v + 1 as up from t where v > 100000"
      run(emptySql, parquet(path)) shouldBe run(emptySql, memory)
    }
  }

  private def withTempPath(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-streamed-folds")
    body(dir.resolve("data.parquet"))
