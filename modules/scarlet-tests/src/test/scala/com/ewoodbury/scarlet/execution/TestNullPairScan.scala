package com.ewoodbury.scarlet.execution
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink, Int32Column}
import com.ewoodbury.scarlet.core.Plan
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check

/**
 * A boxed int-pair scan keeps a later null absent.
 *
 * The first row is a present pair, so classification runs the encode. The null value is on key 2,
 * which the key filter keeps. `collect` of that filtered pair plan is not the oracle:
 * [[com.ewoodbury.scarlet.columnar.internal.BatchCodec.decodeIntPairs]] rejects a clear bit. The
 * bit is read from the interpreted columns. A row-path filter unboxes a null to `0`, so a value
 * filter is not compared to that path.
 */
class TestNullPairScan
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with RowPathSupport
    with NullIntPair
    with ConfLifecycle:

  private val original = originalConf

  override def beforeEach(): Unit =
    super.beforeEach()
    ScarletRuntime.get.shuffle.clear()
    EngineConfig.set(original.copy(columnarExecution = true, threadPoolSize = 1))

  "count" should "include a null value the key filter keeps and publish no batch" in {
    val kept = source.filterKeys((key: Int) => key > 0)
    val (counted, batches, encodes) = measured(kept.count())

    counted shouldBe 5L
    TypedActs.tryCount(kept.plan) shouldBe Some(5L)
    batches shouldBe 0L
    encodes shouldBe 0L
    nullValueKept(kept) shouldBe true
  }

  "filterValues" should "drop a null value without calling the predicate" in {
    val calls = new AtomicInteger
    val filtered = source.filterValues { (value: Int) =>
      calls.incrementAndGet()
      value >= 0
    }

    TypedActs.tryCount(filtered.plan) shouldBe Some(4L)
    calls.get() shouldBe 5
    calls.set(0)
    filtered.count() shouldBe 4L
    calls.get() shouldBe 5
  }

  "sum" should "skip a null value on the one-sided encode" in {
    val values = source.values
    val (summed, batches, encodes) = measured(values.sum)

    summed shouldBe 25L
    TypedActs.trySumInt(values.plan) shouldBe Some(25L)
    batches should be > 0L
    encodes shouldBe 0L
    clearBit(values.plan) shouldBe true
  }

  "reduceByKey" should "unbox a null value when another value for that key arrives" in {
    val reduced = source.filterKeys((key: Int) => key > 0).reduceByKey[Int, Int] { (left, right) =>
      left + right + 1
    }
    val (rows, batches, _) = measured(reduced.collect().toMap)
    val summed = Map(1 -> 10, 2 -> 8, 4 -> -1, 5 -> 0)

    TypedActs.tryRun(reduced.plan) shouldBe defined
    batches should be > 0L
    rows shouldBe summed
    row(reduced.collect().toMap) shouldBe summed
  }

  "countByKey" should "count a null value" in {
    val filtered = source.filterKeys((key: Int) => key > 0)
    nullValueKept(filtered) shouldBe true
    val counted = filtered.countByKey
    val (rows, batches, _) = measured(counted.collect().toMap)

    TypedActs.tryRun(counted.plan) shouldBe defined
    batches should be > 0L
    rows shouldBe Map(1 -> 1, 2 -> 2, 4 -> 1, 5 -> 1)
  }

  "sortByIntKey" should "retain a null value" in {
    val sorted = source.filterKeys((key: Int) => key > 0).sortByIntKey
    val (rows, batches, _) = measured(shown(sorted.collect()))

    TypedActs.tryRun(sorted.plan) shouldBe defined
    batches should be > 0L
    rows shouldBe Seq("1,10", "2,null", "2,7", "4,-1", "5,0")
  }

  "join" should "keep a null value when neither side is filtered" in {
    val right = DatasetPlans.fromIterable(Seq((2, 200), (5, 50)), 1)
    val joined = source.join(right)
    val (rows, batches, _) = measured(shownJoin(joined.collect()).sorted)

    TypedActs.tryRun(joined.plan) shouldBe defined
    batches should be > 0L
    rows shouldBe Seq("2,7,200", "2,null,200", "5,0,50")
  }

  "groupByKey" should "keep the null value the scan kept" in {
    val grouped = source.groupByKey
    val (rows, batches, _) = measured(shownGroups(grouped.collect()))

    TypedActs.tryRun(grouped.plan) shouldBe defined
    batches should be > 0L
    rows shouldBe shownGroups(row(grouped.collect()))
    rows.map(_._1) should contain("2")
    rows.find(pair => Check.same(pair._1, "2")).map(_._2) shouldBe Some("null,7")
  }

  "an owned array" should "fold a filtered count without a primitive encode" in {
    val owned = DatasetPlans.ofIntPairs(Array(1, 2), Array(10, 20), 1)
    val (counted, batches, encodes) = measured(owned.filterKeys((key: Int) => key > 0).count())

    counted shouldBe 2L
    // The one visited range wraps the owned arrays once as a zero-copy pair batch.
    batches shouldBe 1L
    encodes shouldBe 0L
  }

  private def source: Dataset[(Int, Int)] =
    DatasetPlans.fromIterable(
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

  private def measured[A](body: => A): (A, Long, Long) =
    ColumnMetrics.withSink(new CountingSink) {
      val value = body
      (value, ColumnMetrics.batchCount, ColumnMetrics.primitiveEncodeCount)
    }

  private def nullValueKept(data: Dataset[(Int, Int)]): Boolean =
    val op = PhysicalPlanner.lower(data.plan).getOrElse(fail("expected a pair plan"))
    RunNarrow.pairsOf(RunColumns.interpret(op)).exists { batch =>
      val keys = int32(batch, 0)
      val values = int32(batch, 1)
      (0 until batch.length).exists { row =>
        keys.isValid(row) && !values.isValid(row) && values.values(row) == 0
      }
    }

  private def clearBit(plan: Plan[?]): Boolean =
    val op = PhysicalPlanner.lower(plan).getOrElse(fail("expected a columnar plan"))
    RunNarrow.batchesOf(RunColumns.interpret(op)).exists { batch =>
      batch.columns.exists(column => (0 until column.length).exists(row => !column.isValid(row)))
    }

  private def int32(
      batch: com.ewoodbury.scarlet.columnar.internal.ColumnBatch,
      ordinal: Int,
  ): Int32Column =
    batch.columns.lift(ordinal) match
      case Some(column: Int32Column) => column
      case other => fail(s"expected Int32 at $ordinal, got $other")

  /** Named erasure boundary. `productElement` reads a null int without unboxing it. */
  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Null"))
  private def shown(rows: Iterable[Product]): Seq[String] =
    rows.toSeq.map { row =>
      Seq(row.productElement(0), row.productElement(1))
        .map(cellText)
        .mkString(",")
    }

  /**
   * Named erasure boundary. A join value may be null. The token `null` is a clear validity bit.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def shownJoin(rows: Iterable[Product]): Seq[String] =
    rows.toSeq.map { row =>
      val values = row.productElement(1).asInstanceOf[Product]
      Seq(row.productElement(0), values.productElement(0), values.productElement(1))
        .map(cellText)
        .mkString(",")
    }

  /**
   * One group per line. A null value stays the text `null`. Keys are sorted so partition order
   * does not matter. The value iterator is read as references.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def shownGroups(rows: Iterable[(Int, Iterable[Int])]): Seq[(String, String)] =
    rows.toSeq
      .map { pair =>
        val raw = pair.asInstanceOf[Product]
        val values = raw.productElement(1).asInstanceOf[Iterable[Any]]
        val refs = values.iterator.asInstanceOf[Iterator[AnyRef]]
        cellText(raw.productElement(0)) -> refs.map(cellText).mkString(",")
      }
      .sortBy(_._1)

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Null"))
  private def cellText(cell: Any): String = cell match
    case null => "null"
    case value: Int => String.valueOf(value)
    case _ => "other"
