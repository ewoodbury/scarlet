package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink}
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * The cross-engine join sum folds `left * 31 + right` from the probe.
 *
 * Same keys as `filter-join`: `row % 1024` on the build, ten probe copies, two filters. The
 * checksum is that pair over each match. [[MatchCount]] and this fold both skip the match columns.
 * `collect` of the same join still returns the triples.
 */
class TestJoinValueSum
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with JoinCrossSupport:

  private val originalConf = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 64,
        defaultPartitions = 4,
        threadPoolSize = 2,
        spillEnabled = false,
      ),
    )

  override def afterEach(): Unit =
    EngineConfig.set(originalConf)
    ScarletRuntime.get.shuffle.clear()
    ()

  "filter-joinsum" should "sum the written value pair and match the row path" in {
    val joined = crossJoin(4096)
    PhysicalPlanner.lower(joined.plan).map(_.shape) shouldBe Some(
      "HashJoin(Exchange(FilterValue(FilterKey(Scan))), Exchange(Scan))",
    )

    val summed = JoinValueSum.of(joined)
    val triples = joined.collect()
    summed shouldBe fold(triples)
    triples.iterator.map(_ => 1L).sum shouldBe joined.count()
    ScarletRuntime.get.shuffle.clear()
    summed shouldBe fold(row(joined.collect()))

    val parts = interpreted(joined)
    parts.iterator.map(_.length.toLong).sum shouldBe joined.count()
    summed shouldBe JoinValueSum.ofColumns(parts)
  }

  it should "fold the value pair without the match columns collect still writes" in {
    val joined = crossJoin(512)
    val counted = new CountingSink
    val folded = new CountingSink
    val written = new CountingSink
    ColumnMetrics.withSink(counted) {
      val _ = joined.count()
    }
    ScarletRuntime.get.shuffle.clear()
    val total = ColumnMetrics.withSink(folded) {
      JoinValueSum.of(joined)
    }
    ScarletRuntime.get.shuffle.clear()
    val parts = ColumnMetrics.withSink(written) {
      interpreted(joined)
    }

    counted.batchCount shouldBe 0L
    total shouldBe JoinValueSum.ofColumns(parts)
    parts.iterator.map(_.length.toLong).sum shouldBe joined.count()
    written.batchCount should be > folded.batchCount
  }

  it should "skip a null value and keep a present partner" in {
    val left = DatasetPlans.fromIterable(
      Seq(intPair(boxedInt(1), boxedInt(10)), intPair(boxedInt(1), absentInt)),
      1,
    )
    val right = DatasetPlans.ofIntPairs(Array(1), Array(7), 1)
    val joined = left.join(right)

    // A null left value is a match. SUM skips it. The row path would unbox that null to 0.
    JoinValueSum.of(joined) shouldBe 10L * 31L + 7L
    joined.count() shouldBe 2L

    val present = DatasetPlans.ofIntPairs(Array(1), Array(10), 1)
    val probe = DatasetPlans.fromIterable(
      Seq(intPair(boxedInt(1), boxedInt(7)), intPair(boxedInt(1), absentInt)),
      1,
    )
    // A null right value is a match. SUM skips it too.
    JoinValueSum.of(present.join(probe)) shouldBe 10L * 31L + 7L
    present.join(probe).count() shouldBe 2L
  }

  it should "sum duplicate build keys" in {
    val left = DatasetPlans.ofIntPairs(Array(1, 1, 2), Array(10, 11, 20), 2)
    val right = DatasetPlans.ofIntPairs(Array(1, 1), Array(100, 101), 1)

    JoinValueSum.of(left.join(right)) shouldBe 1704L
    val empty = DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 1)
    JoinValueSum.of(left.join(empty)) shouldBe 0L
  }

  private def interpreted(joined: Dataset[(Int, (Int, Int))]) =
    val op = PhysicalPlanner.lower(joined.plan).getOrElse(fail("join did not lower"))
    RunColumns.interpret(op) match
      case Executor.Columns.Triples(parts) => parts
      case other => fail(s"join published $other")

  private def fold(rows: Iterable[(Int, (Int, Int))]): Long =
    rows.iterator.foldLeft(0L) { (total, row) =>
      val pair = row._2
      total + pair._1.toLong * 31L + pair._2.toLong
    }
