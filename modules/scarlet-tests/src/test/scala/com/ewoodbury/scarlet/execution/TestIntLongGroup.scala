package com.ewoodbury.scarlet.execution
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Partition, Plan}
import com.ewoodbury.scarlet.execution.SuiteFixtures.nullKeys
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check

/**
 * `groupByKey` after `mapValues` to long builds the lists on columns.
 *
 * The fake leaves `lower` empty. A null key is dropped. A null value stays in the iterable. A
 * filter of the widening stays a value filter. A non-adding `reduceByKey` of the bare widening is
 * an int-long hash aggregate. Replacing the group with a combine would drop the lists.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Null",
  ),
)
class TestIntLongGroup extends AnyFlatSpec with Matchers with SingleThreadColumnarLifecycle:

  it should "group long values by an int key" in {
    val calls = new AtomicInteger
    val widen: Int => Long = value => {
      val _ = calls.incrementAndGet()
      if (value == 0) 1L << 40 else value.toLong
    }
    val rows = DatasetPlans.ofIntPairs(Array(1, 1, 2), Array(0, 20, 30), 2)
    val grouped = rows.mapValues(widen).groupByKey
    val lowered = PhysicalPlanner.lower(grouped.plan)
    lowered.map(_.shape) shouldBe Some("GroupByKey(Exchange(IntLongMapValue(Scan)))")
    lowered match
      case Some(
            PhysicalOp.Agg(
              PhysicalOp.Exchange(_: PhysicalOp.IntLongMapValue),
              AggForm.GroupByKey,
              _,
            ),
          ) =>
        succeed
      case other => fail(s"expected the int-long group, got $other")

    calls.set(0)
    TypedActs.tryRun(grouped.plan).isDefined shouldBe true
    calls.set(0)
    val sink = new CountingSink
    val found = ColumnMetrics.withSink(sink) {
      ScarletRuntime.get.shuffle.clear()
      grouped.collect()
    }
    sink.batchCount should be > 0L
    calls.get() shouldBe 3
    show(found) shouldBe show(row(grouped.collect()))
    calls.set(0)
    grouped.count() shouldBe 2L
    calls.get() shouldBe 0

    val nullable = nullKeys.mapValues(widen).groupByKey
    calls.set(0)
    val dropped = nullable.collect()
    calls.get() shouldBe 6
    show(dropped) shouldBe show(row(nullable.collect()))

    // A present pair is first, so the scan is classified as int pairs. A leading null component
    // does not witness pairs, and that plan stays on rows. Row `mapValues` then unboxes the null
    // `Int` to `0`, so this collect is not compared to that action. The columnar list keeps the
    // null and does not call the function on it. `0L` would be a present value.
    val keptNull = nullValue.mapValues(widen).groupByKey
    PhysicalPlanner.lower(keptNull.plan).map(_.shape) shouldBe Some(
      "GroupByKey(Exchange(IntLongMapValue(Scan)))",
    )
    calls.set(0)
    val kept = keptNull.collect()
    calls.get() shouldBe 1
    show(kept) shouldBe Seq((1, List("4", "null")))

    val widened = rows.mapValues(widen)
    PhysicalPlanner
      .lower(widened.filterValues((value: Long) => value > 0L).plan)
      .map(_.shape) shouldBe
      Some("FilterValue(IntLongMapValue(Scan))")
    PhysicalPlanner
      .lower(widened.reduceByKey[Int, Long]((left: Long, _: Long) => left).plan)
      .map(_.shape) shouldBe Some("IntLongHashAggregate(Exchange(IntLongMapValue(Scan)))")
  }

  "decodeIntLongSums" should "reject a hole in a key or value" in {
    val present = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int64),
      Vector(
        Int32Column.of(Array(1, 2), Validity.allValid(2), 2),
        Int64Column.of(Array(10L, 20L), Validity.allValid(2), 2),
      ),
      2,
    )
    RunNarrow.decodeIntLongSums(present) shouldBe Vector((1, 10L), (2, 20L))

    val hole = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int64),
      Vector(
        Int32Column.of(Array(1, 0), Validity.pack(2, row => row == 0), 2),
        Int64Column.of(Array(10L, 0L), Validity.allValid(2), 2),
      ),
      2,
    )
    an[IllegalArgumentException] should be thrownBy RunNarrow.decodeIntLongSums(hole)

    val valueHole = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int64),
      Vector(
        Int32Column.of(Array(1, 2), Validity.allValid(2), 2),
        Int64Column.of(Array(10L, 0L), Validity.pack(2, row => row == 0), 2),
      ),
      2,
    )
    an[IllegalArgumentException] should be thrownBy RunNarrow.decodeIntLongSums(valueHole)
  }

  /**
   * Key order is sorted. A null long is the text `null`, so a truncated int cannot match. The
   * iterable is read as references so a null `Long` is not unboxed.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def show(rows: Iterable[(Int, Iterable[Long])]): Seq[(Int, List[String])] =
    rows.iterator
      .map { (key, values) =>
        val raw = values.asInstanceOf[Iterable[AnyRef]]
        val texts = raw.iterator.map { cell =>
          if (Check.isNull(cell)) "null" else Check.text(cell)
        }.toList
        (key, texts)
      }
      .toSeq
      .sortBy(_._1)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def nullValue: Dataset[(Int, Int)] =
    def cell(key: Int, value: Any): (Int, Int) =
      Tuple2(Int.box(key), value).asInstanceOf[(Int, Int)]
    DatasetPlans(
      Plan.Source(
        Seq(Partition(Seq(cell(1, Int.box(4)), cell(1, null)))),
      ),
    )

  /** Row collect. Restores the previous conf. Columnar execution does not stay off. */
  private def row[A](body: => A): A =
    val previous = EngineConfig.get
    try
      EngineConfig.set(previous.copy(columnarExecution = false, threadPoolSize = 1))
      ScarletRuntime.get.shuffle.clear()
      body
    finally
      EngineConfig.set(previous)
      ScarletRuntime.get.shuffle.clear()
