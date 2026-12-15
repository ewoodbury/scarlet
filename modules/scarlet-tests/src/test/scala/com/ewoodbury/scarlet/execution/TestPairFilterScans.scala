package com.ewoodbury.scarlet.execution

import java.util.concurrent.ConcurrentLinkedQueue

import scala.jdk.CollectionConverters.*

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.{ColumnBatches, ColumnMetrics, CountingSink}
import com.ewoodbury.scarlet.core.ScarletConf
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Collect of one pair or triple slot filter decodes a survivor index. It visits each morsel and
 * does not publish a filtered batch. Count of a pair scan folds the owned arrays and publishes no
 * batch. Interpreting the filter, and counting a triple filter, still chain one kernel: one output
 * per morsel and one regroup when a partition is split. Copying each slice would publish one extra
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
    val pairs = DistCollection.ofIntPairs(keys, values, 1).filter { case (key, _) => key % 2 == 0 }
    val cuts = ColumnBatches.cuts(rows, batchSize)

    arm(threads = 1)
    val collected = measure(pairs.collect().toSeq)
    val (counted, ranges) = tracedCount(pairs)

    collected.result shouldBe Seq(0 -> 0, 2 -> 20, 4 -> 40, 6 -> 60, 8 -> 80)
    counted.result shouldBe 5L
    collected.visits shouldBe cuts.length.toLong
    // The count folds stripes, not morsels: one thread over one partition folds one stripe.
    // The trace proves that stripe is the whole partition, visited exactly once, so no row is
    // skipped or folded twice.
    counted.visits shouldBe 1L
    ranges shouldBe Vector((0, 0, rows))
    // The index is decoded in place. Encode is the only published batch.
    collected.batches shouldBe 1L
    // Count folds the owned arrays and does not publish a batch.
    counted.batches shouldBe 0L
    // interpret still chains one kernel: one output per morsel, then one regroup.
    val dense = interpreted(pairs)
    dense.visits shouldBe cuts.length.toLong
    dense.batches shouldBe 1L + cuts.length.toLong + 1L
  }

  it should "visit one zero-length morsel when the partition is empty" in {
    val pairs = DistCollection.ofIntPairs(Array.empty[Int], Array.empty[Int], 1).filter(_ => true)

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
    val pairs = DistCollection.ofIntPairs(keys, values, 2).filter { case (_, value) =>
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
    val build = DistCollection.ofIntPairs(keys, Array.fill(rows)(1), 1)
    val probe = DistCollection.ofIntPairs(keys, Array.fill(rows)(2), 1)
    val joined = build.shuffleHashJoin(probe)
    val filtered = joined.filterJoinKey(key => key % 2 == 0)
    val cuts = ColumnBatches.cuts(rows, batchSize)
    val expected = (0 until rows by 2).map(key => key -> ((1, 2)))

    arm(threads = 1, partitions = 1)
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
    val build = DistCollection.ofIntPairs(keys, Array.tabulate(rows)(row => row * 10), 1)
    val probe = DistCollection.ofIntPairs(keys, Array.tabulate(rows)(row => row + 3), 2)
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
    ScarletConf.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = batchSize,
        defaultShufflePartitions = partitions,
        threadPoolSize = threads,
      ),
    )

  private final case class Footprint[A](result: A, batches: Long, visits: Long)

  private def interpreted(collection: DistCollection[_]): Footprint[Unit] =
    measure {
      val op = PhysicalPlanner.lower(collection.plan).getOrElse(fail("expected a columnar plan"))
      val _ = RunColumns.interpret(op)
    }

  private def measure[A](body: => A): Footprint[A] =
    ScarletRuntime.get.shuffle.clear()
    ColumnMetrics.withSink(new CountingSink) {
      Footprint(body, ColumnMetrics.batchCount, ColumnMetrics.visitCount)
    }

  /**
   * `count` under both sinks: the notes plus every recorded (partition, start, length). Fold
   * workers record concurrently, so the queue absorbs them in any order.
   */
  private def tracedCount(
      pairs: DistCollection[(Int, Int)],
  ): (Footprint[Long], Vector[(Int, Int, Int)]) =
    ScarletRuntime.get.shuffle.clear()
    val ranges = new ConcurrentLinkedQueue[(Int, Int, Int)]
    val notes = ColumnMetrics.withSink(new CountingSink) {
      PairFoldTrace.withSink({ (partition, start, length) =>
        val _ = ranges.add((partition, start, length))
      }) {
        Footprint(pairs.count(), ColumnMetrics.batchCount, ColumnMetrics.visitCount)
      }
    }
    (notes, ranges.asScala.toVector)

  private def rowCollect[A](collection: DistCollection[A]): Seq[A] =
    val saved = ScarletConf.get
    try
      ScarletConf.set(saved.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      collection.collect().toSeq
    finally
      ScarletConf.set(saved)
      ScarletRuntime.get.shuffle.clear()
