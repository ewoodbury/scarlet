package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicReference

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.columnar.internal.RuntimeFilter
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.parquet.{ParquetCountingSource, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Sideways row-group pruning for listed groups: a lone `count(*)` or `sum` group (requested
 * measures only, no unrequested Sum/Min/Max bundle) and a `HAVING` group must still trace back to
 * the Parquet scan and read only the row groups holding the left keys.
 */
final class TestSidewaysSumGroupPruning721
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycleNoClear:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    RuntimeFilter.resetForTest()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8,
        threadPoolSize = 2,
        defaultPartitions = 2,
        broadcastJoinThreshold = 0L,
        spillEnabled = false,
      ),
    )

  private val innerSchema = Vector(
    ColumnField("k", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
  )

  private def innerData(): Dataset[Row] =
    val ids = (1 to 300).toArray
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", ids),
        WideInput.ints("v", ids),
      ),
      1,
    )

  private def outer(values: Array[Int]): Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.ints("k", values)), 1)

  private def rowsOf(result: QueryResult): Vector[Vector[Cell]] = result match
    case QueryResult.Rows(rows) => rows.collect().map(_.cells).toVector
    case QueryResult.Value(value, _) => fail(s"expected rows, got $value")

  private def runBoth(sql: String, tables: Map[String, Dataset[Row]]): Vector[Vector[Cell]] =
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
    val columnar = rowsOf(Sql.run(sql, tables))
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    val rowPath = rowsOf(Sql.run(sql, tables))
    columnar shouldBe rowPath
    columnar

  private def withInner(body: (Path, AtomicReference[Vector[Int]]) => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-sideways-sum-721")
    val path = dir.resolve("inner.parquet")
    val seen = new AtomicReference[Vector[Int]](Vector.empty)
    try
      ParquetWriter.write(innerData(), path, rowGroupRows = 100)
      body(path, seen)
    finally
      val _ = Files.deleteIfExists(path)
      val _ = Files.deleteIfExists(dir)

  private def counting(path: Path, seen: AtomicReference[Vector[Int]]) =
    ParquetCountingSource(
      path,
      innerSchema,
      (group, _) => {
        val _ = seen.updateAndGet(found => found :+ group)
      },
    )

  "a lone count group" should "prune row groups outside the left keys" in {
    withInner { (path, seen) =>
      val tables = Map[String, Dataset[Row]](
        "o" -> outer(Array(150, 160)),
        "li" -> Dataset.fromSource(counting(path, seen)),
      )
      val sql =
        "select o.k, g.c from o join (select k, count(*) as c from li group by k) g " +
          "on o.k = g.k order by o.k"
      runBoth(sql, tables) shouldBe Vector(
        Vector(Cell.Int32(150), Cell.Int64(1)),
        Vector(Cell.Int32(160), Cell.Int64(1)),
      )
      seen.get().distinct shouldBe Vector(1)
      RuntimeFilter.filtersBuiltForTest should be >= 1
    }
  }

  "a lone sum group" should "prune row groups outside the left keys" in {
    withInner { (path, seen) =>
      val tables = Map[String, Dataset[Row]](
        "o" -> outer(Array(150, 160)),
        "li" -> Dataset.fromSource(counting(path, seen)),
      )
      val sql =
        "select o.k, g.s from o join (select k, sum(v) as s from li group by k) g " +
          "on o.k = g.k order by o.k"
      runBoth(sql, tables) shouldBe Vector(
        Vector(Cell.Int32(150), Cell.Int64(150)),
        Vector(Cell.Int32(160), Cell.Int64(160)),
      )
      seen.get().distinct shouldBe Vector(1)
      RuntimeFilter.filtersBuiltForTest should be >= 1
    }
  }

  "a HAVING group" should "prune row groups outside the left keys" in {
    withInner { (path, seen) =>
      val tables = Map[String, Dataset[Row]](
        "o" -> outer(Array(150, 160)),
        "li" -> Dataset.fromSource(counting(path, seen)),
      )
      val sql =
        "select o.k, g.c from o join " +
          "(select k, count(*) as c from li group by k having count(*) > 0) g " +
          "on o.k = g.k order by o.k"
      runBoth(sql, tables) shouldBe Vector(
        Vector(Cell.Int32(150), Cell.Int64(1)),
        Vector(Cell.Int32(160), Cell.Int64(1)),
      )
      seen.get().distinct shouldBe Vector(1)
      RuntimeFilter.filtersBuiltForTest should be >= 1
    }
  }

  "a lone sum group with no matching outer keys" should "return empty and prune non-matching row groups" in {
    withInner { (path, seen) =>
      val tables = Map[String, Dataset[Row]](
        "o" -> outer(Array(150, 160)),
        "li" -> Dataset.fromSource(counting(path, seen)),
      )
      val sql =
        "select o.k, g.s from o join (select k, sum(v) as s from li where v > 200 group by k) g " +
          "on o.k = g.k order by o.k"
      runBoth(sql, tables) shouldBe Vector.empty[Vector[Cell]]
      seen.get().distinct shouldBe Vector(1)
      RuntimeFilter.filtersBuiltForTest should be >= 1
    }
  }

  "a lone sum group with all-null values for matching keys" should "keep null sum and match row path" in {
    val dir = Files.createTempDirectory("scarlet-sideways-sum-null-721")
    val path = dir.resolve("inner_null.parquet")
    val seen = new AtomicReference[Vector[Int]](Vector.empty)
    try
      val ids = (1 to 300).toArray
      val present = Array.tabulate(300)(i => i + 1 != 150)
      val data = DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", ids),
          WideInput.nullableInts("v", ids, present),
        ),
        1,
      )
      ParquetWriter.write(data, path, rowGroupRows = 100)
      val tables = Map[String, Dataset[Row]](
        "o" -> outer(Array(150, 160)),
        "li" -> Dataset.fromSource(counting(path, seen)),
      )
      val sql =
        "select o.k, g.s from o join (select k, sum(v) as s from li group by k) g " +
          "on o.k = g.k order by o.k"
      runBoth(sql, tables) shouldBe Vector(
        Vector(Cell.Int32(150), Cell.Null),
        Vector(Cell.Int32(160), Cell.Int64(160)),
      )
      seen.get().distinct shouldBe Vector(1)
      RuntimeFilter.filtersBuiltForTest should be >= 1
    finally
      val _ = Files.deleteIfExists(path)
      val _ = Files.deleteIfExists(dir)
  }

end TestSidewaysSumGroupPruning721
