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
 * A join whose right side groups a Parquet scan on the join key evaluates the left first and
 * pushes its keys into the right scan, so the group reads only matching row groups. Results must
 * match the row path, including null keys, empty outer sides, left joins, and right outer joins
 * (which never take this path).
 */
final class TestSidewaysGroupJoin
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
    ColumnField("payload", ColumnKind.Utf8),
  )

  private def innerData(): Dataset[Row] =
    val ids = (1 to 300).toArray
    val present = Array.fill(300)(true)
    present(4) = false // k = 5 is null
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", ids, present),
        WideInput.strings("payload", ids.map(id => s"p$id")),
      ),
      1,
    )

  private def outer(values: Array[Int], present: Array[Boolean]): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.nullableInts("k", values, present)),
      1,
    )

  private def rowsOf(result: QueryResult): Vector[Vector[Cell]] = result match
    case QueryResult.Rows(rows) => rows.collect().map(_.cells).toVector
    case QueryResult.Value(value, _) => fail(s"expected rows, got $value")

  private def withInner(body: (Path, AtomicReference[Vector[(Int, Int)]]) => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-sideways-group-join")
    val path = dir.resolve("inner.parquet")
    val seen = new AtomicReference[Vector[(Int, Int)]](Vector.empty)
    try
      ParquetWriter.write(innerData(), path, rowGroupRows = 100)
      body(path, seen)
    finally
      val _ = Files.deleteIfExists(path)
      val _ = Files.deleteIfExists(dir)

  private def runBoth(sql: String, tables: Map[String, Dataset[Row]]): Vector[Vector[Cell]] =
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
    val columnar = rowsOf(Sql.run(sql, tables))
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    val rowPath = rowsOf(Sql.run(sql, tables))
    columnar shouldBe rowPath
    columnar

  "a grouped Parquet inner side" should "prune row groups outside the left keys" in {
    withInner { (path, seen) =>
      val probe = ParquetCountingSource(
        path,
        innerSchema,
        (group, leaf) => {
          val _ = seen.updateAndGet(found => found :+ (group, leaf))
        },
      )
      val tables = Map[String, Dataset[Row]](
        "o" -> outer(Array(150, 160), Array(true, true)),
        "li" -> Dataset.fromSource(probe),
      )
      val sql =
        "select o.k, g.c from o join (select k, count(*) as c from li group by k) g " +
          "on o.k = g.k order by o.k"
      val got = runBoth(sql, tables)
      got shouldBe Vector(
        Vector(Cell.Int32(150), Cell.Int64(1)),
        Vector(Cell.Int32(160), Cell.Int64(1)),
      )
      seen.get().map(_._1).distinct shouldBe Vector(1)
      RuntimeFilter.filtersBuiltForTest should be >= 1
    }
  }

  it should "keep left-join unmatched rows and drop null keys on both sides" in {
    withInner { (path, _) =>
      val tables = Map[String, Dataset[Row]](
        "o" -> outer(Array(150, 999, 0), Array(true, true, false)),
        "li" -> Dataset.fromSource(ParquetCountingSource(path, innerSchema, (_, _) => ())),
      )
      val sql =
        "select o.k, g.c from o left join (select k, count(*) as c from li group by k) g " +
          "on o.k = g.k order by o.k"
      runBoth(sql, tables) shouldBe Vector(
        Vector(Cell.Int32(150), Cell.Int64(1)),
        Vector(Cell.Int32(999), Cell.Null),
        Vector(Cell.Null, Cell.Null),
      )
    }
  }

  it should "return no rows for an empty outer side" in {
    withInner { (path, _) =>
      val tables = Map[String, Dataset[Row]](
        "o" -> outer(Array.empty[Int], Array.empty[Boolean]),
        "li" -> Dataset.fromSource(ParquetCountingSource(path, innerSchema, (_, _) => ())),
      )
      val sql =
        "select o.k, g.c from o join (select k, count(*) as c from li group by k) g " +
          "on o.k = g.k order by o.k"
      runBoth(sql, tables) shouldBe Vector.empty[Vector[Cell]]
    }
  }

  it should "decline when a limit sits after the group" in {
    withInner { (path, _) =>
      val tables = Map[String, Dataset[Row]](
        "o" -> outer(Array(150, 160, 999), Array(true, true, true)),
        "li" -> Dataset.fromSource(ParquetCountingSource(path, innerSchema, (_, _) => ())),
      )
      // The limit barrier keeps the group chain off the sideways path; results must
      // still match the row path.
      val sql =
        "select o.k, g.c from o join " +
          "(select k, count(*) as c from li group by k order by k limit 300) g " +
          "on o.k = g.k order by o.k"
      runBoth(sql, tables) shouldBe Vector(
        Vector(Cell.Int32(150), Cell.Int64(1)),
        Vector(Cell.Int32(160), Cell.Int64(1)),
      )
    }
  }

  "an EXISTS over a grouped inner side" should "match the row path" in {
    withInner { (path, _) =>
      val tables = Map[String, Dataset[Row]](
        "o" -> outer(Array(150, 999, 0), Array(true, true, false)),
        "li" -> Dataset.fromSource(ParquetCountingSource(path, innerSchema, (_, _) => ())),
      )
      val sql =
        "select o.k from o where exists (select 1 from li where li.k = o.k) order by o.k"
      runBoth(sql, tables) shouldBe Vector(Vector(Cell.Int32(150)))
    }
  }

end TestSidewaysGroupJoin
