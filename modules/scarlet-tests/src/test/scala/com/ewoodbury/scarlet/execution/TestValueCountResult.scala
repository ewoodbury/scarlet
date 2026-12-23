package com.ewoodbury.scarlet.execution

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger

import scala.jdk.CollectionConverters.*

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Result pins for a typed value count over int pair columns, whatever kernel counts it: the same
 * count as a brute-force reference for the `value-count` and `filter-count` shapes, a key filter
 * alone, a whole-row filter, empty input, and one and four partitions, plus the null behaviour of
 * a boxed source. The visit contract is pinned in the new form: every row range is visited exactly
 * once, and each row's keep is evaluated exactly once. These tests assert no route and no batch
 * shape, so they hold on either side of the move to the SQL count kernel.
 */
class TestValueCountResult
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycle:

  override def beforeEach(): Unit =
    super.beforeEach()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8,
        threadPoolSize = 2,
      ),
    )
    ScarletRuntime.get.shuffle.clear()

  private val rows = 400
  private val keys = Array.tabulate(rows)(row => row % 200)
  private val values = Array.tabulate(rows)(row => if (row % 7 == 0) then -row else row)

  private def reference(keep: (Int, Int) => Boolean): Long =
    keys.indices.foldLeft(0L) { (total, row) =>
      if (keep(keys(row), values(row))) then total + 1L else total
    }

  "a value count" should "match the reference for the value-count shape in one and four partitions" in {
    List(1, 4).foreach { parts =>
      DatasetPlans
        .ofIntPairs(keys, values, parts)
        .filterValues((value: Int) => value >= 0)
        .count() shouldBe reference((_, value) => value >= 0)
    }
  }

  it should "match the reference for the filter-count shape in one and four partitions" in {
    List(1, 4).foreach { parts =>
      DatasetPlans
        .ofIntPairs(keys, values, parts)
        .filterKeys((key: Int) => key % 3 != 0)
        .filterValues((value: Int) => value >= 0)
        .count() shouldBe reference((key, value) => key % 3 != 0 && value >= 0)
    }
  }

  it should "match the reference under a key filter alone" in {
    DatasetPlans
      .ofIntPairs(keys, values, 2)
      .filterKeys((key: Int) => key % 3 != 0)
      .count() shouldBe reference((key, _) => key % 3 != 0)
  }

  it should "match the reference under a whole-row filter" in {
    DatasetPlans
      .ofIntPairs(keys, values, 2)
      .filter { case (key, value) => key % 3 != 0 && value >= 0 }
      .count() shouldBe reference((key, value) => key % 3 != 0 && value >= 0)
  }

  it should "count an empty source as zero in one and four partitions" in {
    List(1, 4).foreach { parts =>
      DatasetPlans
        .ofIntPairs(Array.empty[Int], Array.empty[Int], parts)
        .filterValues((value: Int) => value >= 0)
        .count() shouldBe 0L
    }
  }

  it should "keep the null behaviour of a boxed source" in {
    /* The null value sits on key 2, which the key filter keeps: the count is the five present
     * keys. */
    // The value filter drops the null value and the one negative, leaving four.
    val boxed = DatasetPlans.fromIterable(
      Seq(
        (1, 10),
        erased(Some(2), None),
        (2, 7),
        (5, 0),
        (4, -1),
        (0, 9),
      ),
      1,
    )
    boxed.filterKeys((key: Int) => key > 0).count() shouldBe 5L
    boxed.filterValues((value: Int) => value >= 0).count() shouldBe 4L
  }

  it should "visit each row range exactly once" in {
    List(1, 4).foreach { parts =>
      val (count, ranges) = tracedCount(
        DatasetPlans
          .ofIntPairs(keys, values, parts)
          .filterKeys((key: Int) => key % 3 != 0)
          .filterValues((value: Int) => value >= 0),
      )
      count shouldBe reference((key, value) => key % 3 != 0 && value >= 0)
      everyRangeVisitedOnce(ranges, partitionLengths(rows, parts))
    }
    val (emptyCount, emptyRanges) = tracedCount(
      DatasetPlans
        .ofIntPairs(Array.empty[Int], Array.empty[Int], 4)
        .filterValues((value: Int) => value >= 0),
    )
    emptyCount shouldBe 0L
    everyRangeVisitedOnce(emptyRanges, Vector.fill(4)(0))
  }

  it should "visit each row range exactly once under a whole-row filter" in {
    val (count, ranges) = tracedCount(
      DatasetPlans
        .ofIntPairs(keys, values, 2)
        .filter { case (key, value) => key % 3 != 0 && value >= 0 },
    )
    count shouldBe reference((key, value) => key % 3 != 0 && value >= 0)
    everyRangeVisitedOnce(ranges, partitionLengths(rows, 2))
  }

  it should "evaluate each row's keep exactly once" in {
    val calls = new AtomicInteger
    val counted = DatasetPlans
      .ofIntPairs(keys, values, 4)
      .filterValues((value: Int) => {
        val _ = calls.incrementAndGet()
        value >= 0
      })
      .count()
    counted shouldBe reference((_, value) => value >= 0)
    // The count kernel evaluated the keep once per row: no range was visited twice or skipped.
    calls.get() shouldBe rows
  }

  /** The partition split `ofIntPairs` makes: the first `rows % parts` partitions are longer. */
  private def partitionLengths(rows: Int, parts: Int): Vector[Int] =
    val base = rows / parts
    val extra = rows % parts
    Vector.tabulate(parts)(part => base + (if (part < extra) then 1 else 0))

  /**
   * The count, and every owned range it visited as `(partition, start, length)`. Count workers
   * record concurrently, so the queue absorbs them in any order.
   */
  private def tracedCount(filtered: Dataset[(Int, Int)]): (Long, Vector[(Int, Int, Int)]) =
    val ranges = new ConcurrentLinkedQueue[(Int, Int, Int)]
    val count = PairFoldTrace.withSink({ (partition, start, length) =>
      val _ = ranges.add((partition, start, length))
    })(filtered.count())
    (count, ranges.asScala.toVector)

  /**
   * Every row range is visited exactly once: the recorded ranges of one partition are disjoint and
   * cover `[0, length)`, an empty partition is its one empty range, and every partition is
   * visited. A skipped or doubled range, or a cut that drops or overlaps a row, fails here.
   */
  private def everyRangeVisitedOnce(
      ranges: Vector[(Int, Int, Int)],
      lengths: Vector[Int],
  ): Unit =
    ranges.map(_._1).distinct.sorted.toList shouldBe lengths.indices.toList
    lengths.zipWithIndex.foreach { case (length, partition) =>
      val own = ranges
        .collect { case (p, start, span) if p == partition => (start, span) }
        .sortBy(_._1)
      if (length == 0) then own shouldBe Vector((0, 0))
      else
        own.foldLeft(0) { (covered, range) =>
          range._1 shouldBe covered
          covered + range._2
        } shouldBe length
    }

  /** Named erasure boundary: a null component stays absent through `productElement`. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def erased(key: Option[Int], value: Option[Int]): (Int, Int) =
    val left: AnyRef = key match
      case Some(present) => Int.box(present)
      case None => null
    val right: AnyRef = value match
      case Some(present) => Int.box(present)
      case None => null
    Tuple2(left, right).asInstanceOf[(Int, Int)]
