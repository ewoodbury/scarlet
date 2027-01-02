package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{ColumnBatches, ColumnMetrics, CountingSink}
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Collect of one pair or triple slot filter decodes a survivor index. It visits each morsel and
 * does not publish a filtered batch. Count of a pair scan cuts span pieces and wraps each visited
 * owned range as a zero-copy pair batch on the SQL count kernel, publishing no copied batch.
 * Interpreting the filter, and counting a triple filter, still chain one kernel: one output per
 * morsel and one regroup when a partition is split. Copying each slice would publish one extra
 * batch per visit, and that batch count rejects it.
 */
class TestPairFilterScans
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycleSink:

  private val batchSize = 4

  "a pair filter" should "visit each morsel and publish no slice batch" in {
    val rows = 10
    val keys = Array.tabulate(rows)(identity)
    val values = Array.tabulate(rows)(row => row * 10)
    val pairs = DatasetPlans.ofIntPairs(keys, values, 1).filter { case (key, _) => key % 2 == 0 }
    val cuts = ColumnBatches.cuts(rows, batchSize)

    arm(threads = 1)
    val collected = measure(pairs.collect().toSeq)
    val counted = measure(pairs.count())

    collected.result shouldBe Seq(0 -> 0, 2 -> 20, 4 -> 40, 6 -> 60, 8 -> 80)
    counted.result shouldBe 5L
    collected.visits shouldBe cuts.length.toLong
    // The count cuts its ranges by the span policy, not by morsels: 10 rows in one partition are
    // one range.
    counted.visits shouldBe 1L
    // The index is decoded in place. Encode is the only published batch.
    collected.batches shouldBe 1L
    // Count wraps each visited range as a zero-copy pair batch on the SQL count kernel: one per
    // visited range, no copied batch.
    counted.batches shouldBe 1L
    // interpret still chains one kernel: one output per morsel, then one regroup.
    val dense = interpreted(pairs)
    dense.visits shouldBe cuts.length.toLong
    dense.batches shouldBe 1L + cuts.length.toLong + 1L
  }

  it should "visit one zero-length morsel when the partition is empty" in {
    val pairs = DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 1).filter(_ => true)

    arm(threads = 1)
    val collected = measure(pairs.collect().toSeq)

    collected.result shouldBe Seq.empty[(Int, Int)]
    collected.visits shouldBe 1L
    collected.batches shouldBe 1L
    val dense = interpreted(pairs)
    dense.visits shouldBe 1L
    dense.batches shouldBe 2L
  }

  it should "keep partition order when morsels split a pair filter" in {
    val rows = 15
    val keys = Array.tabulate(rows)(identity)
    val values = Array.tabulate(rows)(row => row * 10)
    val pairs = DatasetPlans.ofIntPairs(keys, values, 2).filter { case (_, value) =>
      value % 20 == 0
    }
    val lengths = Seq(8, 7)
    val visits = lengths.map(length => ColumnBatches.cuts(length, batchSize).length).sum

    arm(threads = 4)
    val collected = measure(pairs.collect().toSeq)

    collected.result shouldBe Seq(
      0 -> 0,
      2 -> 20,
      4 -> 40,
      6 -> 60,
      8 -> 80,
      10 -> 100,
      12 -> 120,
      14 -> 140,
    )
    collected.visits shouldBe visits.toLong
    collected.batches shouldBe 2L
    val dense = interpreted(pairs)
    dense.visits shouldBe visits.toLong
    dense.batches shouldBe 2L + visits.toLong + 2L
  }

  "a triple filter" should "visit each morsel of the join output and publish no slice batch" in {
    val rows = 10
    val keys = Array.tabulate(rows)(identity)
    val build = DatasetPlans.ofIntPairs(keys, Array.fill(rows)(1), 1)
    val probe = DatasetPlans.ofIntPairs(keys, Array.fill(rows)(2), 1)
    val joined = build.shuffleHashJoin(probe)
    val filtered = joined.filterJoinKey(key => key % 2 == 0)
    val cuts = ColumnBatches.cuts(rows, batchSize)
    val expected = (0 until rows by 2).map(key => key -> ((1, 2)))

    arm(threads = 1, partitions = 1)
    // The first collect of a JVM publishes more batches, so it is not one of those compared.
    val _ = joined.collect()
    val countedJoin = measure(joined.count())
    val plain = measure(joined.collect().toSeq)
    val collected = measure(filtered.collect().toSeq)
    val counted = measure(filtered.count())

    collected.result shouldBe expected
    counted.result shouldBe expected.length.toLong
    countedJoin.result shouldBe rows.toLong
    // The owned count reads each source morsel and publishes no batch.
    countedJoin.batches shouldBe 0L
    countedJoin.visits shouldBe (sourceMorsels(rows, 1) * 2).toLong
    // The filter visits each morsel of the written join and does not publish a slice.
    collected.visits - plain.visits shouldBe cuts.length.toLong
    counted.visits - plain.visits shouldBe cuts.length.toLong
    collected.batches shouldBe plain.batches
    // Filtered count adds one batch per morsel and one regroup on top of that match batch.
    counted.batches - plain.batches shouldBe cuts.length.toLong + 1L
  }

  it should "keep partition order when morsels split a triple filter" in {
    val rows = 9
    val keys = Array.tabulate(rows)(_ + 1)
    val build = DatasetPlans.ofIntPairs(keys, Array.tabulate(rows)(row => row * 10), 1)
    val probe = DatasetPlans.ofIntPairs(keys, Array.tabulate(rows)(row => row + 3), 2)
    val joined = build.join(probe)
    val filtered = joined.filterJoinLeft(left => left % 20 == 0)
    // Even keys fill a 4-row partition (one morsel). Odd keys fill a 5-row partition (two).
    val filterVisits =
      ColumnBatches.cuts(4, batchSize).length + ColumnBatches.cuts(5, batchSize).length

    arm(threads = 4, partitions = 2)
    val countedJoin = measure(joined.count())
    val plain = measure(joined.collect().toSeq)
    val collected = measure(filtered.collect().toSeq)
    val rowResult = rowCollect(filtered)

    collected.result shouldBe rowResult
    countedJoin.result shouldBe rows.toLong
    // Broadcast count publishes the joined batches. Hash count publishes none.
    countedJoin.batches shouldBe 4L
    countedJoin.visits shouldBe 1L
    // The filter visits each output morsel and does not publish a copied slice.
    collected.visits - plain.visits shouldBe filterVisits.toLong
    collected.batches shouldBe plain.batches
  }

  /** Morsels one `ofIntPairs` side cuts, with the remainder on the leading partitions. */
  private def sourceMorsels(rows: Int, partitions: Int): Int =
    val base = rows / partitions
    val extra = rows % partitions
    (0 until partitions).map { index =>
      val length = base + (if (index < extra) then 1 else 0)
      ColumnBatches.cuts(length, batchSize).length
    }.sum

  private def arm(threads: Int, partitions: Int = 4): Unit =
    ScarletRuntime.get.shuffle.clear()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = batchSize,
        defaultPartitions = partitions,
        threadPoolSize = threads,
      ),
    )

  private final case class Footprint[A](result: A, batches: Long, visits: Long)

  private def interpreted(collection: Dataset[?]): Footprint[Unit] =
    measure {
      val op = PhysicalPlanner.lower(collection.plan).getOrElse(fail("expected a columnar plan"))
      val _ = RunColumns.interpret(op)
    }

  private def measure[A](body: => A): Footprint[A] =
    ScarletRuntime.get.shuffle.clear()
    ColumnMetrics.withSink(new CountingSink) {
      Footprint(body, ColumnMetrics.batchCount, ColumnMetrics.visitCount)
    }

  private def rowCollect[A](collection: Dataset[A]): Seq[A] =
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      collection.collect().toSeq
    finally
      EngineConfig.set(saved)
      ScarletRuntime.get.shuffle.clear()
