package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink, NoOpSink}
import com.ewoodbury.scarlet.core.Cell
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Twin queries across the typed API, the wide API, and SQL.
 *
 * Each case pins the value checksum, the output partition count, the lowered physical shape, and
 * that [[CountingSink]] saw a batch or a fused fold so a silent [[ColumnarFallback]] row rerun
 * fails. Wide broadcast join is pinned at one output partition per probe partition; group, sort,
 * and limit are pinned at one output partition. Wide hash joins emit one partition per shuffle
 * partition (see PlanParityScale). The 1e5 and 1e6 scale pins run nightly and on demand, not on
 * every PR. A small DuckDB conformance slice lives in TestDuckConformance. A Postgres oracle is
 * still deferred.
 */
class TestPlanParity extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      original.copy(
        columnarExecution = true,
        columnarBatchSize = 8192,
        threadPoolSize = 2,
        defaultPartitions = PlanParityChecksums.ShufflePartitions,
        spillEnabled = false,
      ),
    )
    ScarletRuntime.get.shuffle.clear()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    ColumnMetrics.restore(NoOpSink)
    EngineConfig.set(original)
    ()

  import PlanParityChecksums.*
  import PlanParityFixtures.*

  "a filter" should "agree across typed, wide, and SQL and stay columnar" in {
    val typed = PlanParity.runPairs(typedFilter, ordered = false)
    val wide = PlanParity.runWide(wideFilter, ordered = false)
    val sql = PlanParity.runSql("select k, q from sales where q >= 5", tables, ordered = false)
    agree(Filter, typed, wide, sql)
    pin(typed, SourcePartitions, TypedFilterShape)
    pin(wide, SourcePartitions, WideFilterShape)
    pin(sql, SourcePartitions, WideFilterShape)
  }

  "a project" should "agree across wide and SQL and stay columnar" in {
    val wide = PlanParity.runWide(wideProject, ordered = false)
    val sql = PlanParity.runSql("select id, price from priced", tables, ordered = false)
    agree(Project, wide, sql)
    pin(wide, SourcePartitions, WideProjectShape)
    pin(sql, SourcePartitions, WideProjectShape)
  }

  "a compute" should "agree across typed, wide, and SQL and stay columnar" in {
    val typed = PlanParity.runPairs(typedProduct, ordered = false)
    val wide = PlanParity.runWide(wideCompute, ordered = false)
    val sql = PlanParity.runSql(
      "select price, price * discount from priced",
      tables,
      ordered = false,
    )
    agree(Compute, typed, wide, sql)
    pin(typed, SourcePartitions, TypedComputeShape)
    pin(wide, SourcePartitions, WideComputeShape)
    pin(sql, SourcePartitions, SqlComputeShape)
  }

  "a join" should "agree on values, gather wide and SQL to one partition per probe partition, and stay columnar" in {
    val typed = PlanParity.runNestedJoin(typedJoin, ordered = false)
    val wide = PlanParity.runWide(wideJoin, ordered = false)
    val sql = PlanParity.runSql(
      "select lefts.k, lefts.q, rights.p from lefts join rights on lefts.k = rights.k",
      tables,
      ordered = false,
    )
    agree(Join, typed, wide, sql)
    pin(typed, SourcePartitions, TypedJoinShape)
    pin(wide, SourcePartitions, WideJoinShape)
    pin(sql, SourcePartitions, WideJoinShape)
  }

  "a group" should "agree on values, emit one partition per shuffle partition, and stay columnar" in {
    val typed = PlanParity.runCountSum(typedGroup, ordered = false)
    val wide = PlanParity.runWide(wideGroup, ordered = false, columns = Vector(0, 1, 2))
    val sql = PlanParity.runSql(
      "select k, count(*), sum(q) from sales group by k",
      tables,
      ordered = false,
    )
    agree(Group, typed, wide, sql)
    pin(typed, ShufflePartitions, TypedGroupShape)
    pin(wide, ShufflePartitions, WideGroupShape)
    pin(sql, ShufflePartitions, SqlGroupShape)
  }

  "a sort" should "agree on order, gather wide and SQL to one partition, and stay columnar" in {
    val typed = PlanParity.runPairs(typedSort, ordered = true)
    val wide = PlanParity.runWide(wideSort, ordered = true)
    val sql = PlanParity.runSql("select k, q from sales order by k", tables, ordered = true)
    agree(Sort, typed, wide, sql)
    pin(typed, ShufflePartitions, TypedSortShape)
    pin(wide, GatheredPartitions, WideSortShape)
    pin(sql, GatheredPartitions, WideSortShape)
  }

  "a limit" should "agree on the first three sorted rows and stay columnar" in {
    val sink = new CountingSink
    val taken = ColumnMetrics.withSink(sink) {
      typedSort.take(3)
    }
    val typedChecksum = PlanParity.takeChecksum(taken, ordered = true) { pair =>
      Vector(Cell.Int32(pair._1), Cell.Int32(pair._2))
    }
    val wide = PlanParity.runWide(wideLimit, ordered = true)
    val sql = PlanParity.runSql(
      "select k, q from sales order by k limit 3",
      tables,
      ordered = true,
    )
    typedChecksum shouldBe Limit
    (sink.batchCount > 0L || sink.fusedCount > 0L) shouldBe true
    agree(Limit, wide, sql)
    pin(wide, GatheredPartitions, WideLimitShape)
    pin(sql, GatheredPartitions, WideLimitShape)
  }

  private def agree(expected: Long, runs: ParityRun*): Unit =
    runs.foreach { run =>
      run.stayedColumnar shouldBe true
      run.checksum shouldBe expected
    }

  private def pin(run: ParityRun, partitions: Int, shape: String): Unit =
    run.partitions shouldBe partitions
    run.shape shouldBe shape
