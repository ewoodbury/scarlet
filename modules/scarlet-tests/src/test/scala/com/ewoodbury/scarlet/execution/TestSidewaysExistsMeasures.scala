package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicReference

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.parquet.{ParquetCountingSource, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * An `EXISTS` with an inequality groups the inner scan with a min and a distinct count, then reads
 * the last measure. The group also emits a count, so the scan lookup must number that column for
 * the outer keys to reach the scan.
 */
final class TestSidewaysExistsMeasures
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycleNoClear:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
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

  private val schema =
    Vector(ColumnField("k", ColumnKind.Int32), ColumnField("s", ColumnKind.Int32))

  // Two rows per key 1 to 150. Even keys have suppliers 1 and 2, odd keys supplier 1 twice.
  private def items: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array.tabulate(300)(row => row / 2 + 1)),
        WideInput.ints(
          "s",
          Array.tabulate(300) { row =>
            if (row / 2 + 1) % 2 == 0 && row % 2 == 1 then 2 else 1
          },
        ),
      ),
      1,
    )

  // Keys 60, 61 and 62 all sit in the second of three row groups.
  private def outer: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(60, 61, 62)),
        WideInput.ints("s", Array(1, 1, 2)),
      ),
      1,
    )

  private def keys(sql: String, path: Path, columnar: Boolean): (Vector[Vector[Cell]], Set[Int]) =
    val read = new AtomicReference(Set.empty[Int])
    val source = ParquetCountingSource(
      path,
      schema,
      (group, _) => {
        val _ = read.updateAndGet(found => found + group)
      },
    )
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = columnar))
    Sql.run(sql, Map("o" -> outer, "li" -> Dataset.fromSource(source))) match
      case QueryResult.Rows(rows) => (rows.collect().map(_.cells).toVector, read.get())
      case QueryResult.Value(value, _) => fail(s"expected rows, got $value")

  private def check(condition: String, expected: Vector[Int]): Unit =
    val dir = Files.createTempDirectory("scarlet-sideways-exists")
    val path = dir.resolve("items.parquet")
    try
      ParquetWriter.write(items, path, rowGroupRows = 100)
      val sql = s"select o.k from o where $condition order by o.k"
      val wanted = expected.map(key => Vector[Cell](Cell.Int32(key)))
      val (found, groups) = keys(sql, path, columnar = true)
      found shouldBe wanted
      groups shouldBe Set(1)
      keys(sql, path, columnar = false)._1 shouldBe wanted
    finally
      val _ = Files.deleteIfExists(path)
      val _ = Files.deleteIfExists(dir)

  private val another = "(select * from li where li.k = o.k and li.s <> o.s)"

  "an EXISTS with an inequality" should "read only the row group that holds the outer keys" in {
    check(s"exists $another", Vector(60, 62))
  }

  "a NOT EXISTS with an inequality" should "read only the row group that holds the outer keys" in {
    check(s"not exists $another", Vector(61))
  }

end TestSidewaysExistsMeasures
