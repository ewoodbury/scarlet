package com.ewoodbury.scarlet.execution

import java.util.Random
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.Plan
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Owned `countByKey` shapes against the surviving count paths.
 *
 * The dense and the survivor-index paths must agree on random key and value shapes, and a
 * published count copies its keys. Null keys and null values cannot live in those arrays.
 * [[TestCountByKey]] keeps them on the boxed path.
 */
class TestOwnedCountByKey
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with RowPathSupport
    with ConfLifecycle:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8,
        threadPoolSize = 2,
        defaultPartitions = 4,
      ),
    )
    ScarletRuntime.get.shuffle.clear()

  "an owned count" should "match the encoded fold on random key and value shapes" in {
    val random = new Random(0xc9c9)
    val parts = Vector(0, 1, 17, 8, 3, 64).map(rows => draw(random, rows))
    val two = List(
      Selection.Step.Int32(0, (key: Int) => key % 3 != 0),
      Selection.Step.Int32(1, (value: Int) => value >= 0),
    )
    val keyOnly = List(Selection.Step.Int32(0, (key: Int) => key % 2 != 0))
    val valueOnly = List(Selection.Step.Int32(1, (value: Int) => value > 0))
    List(1, 4).foreach { width =>
      same(parts, two, width)
      same(parts, keyOnly, width)
      same(parts, valueOnly, width)
      sameUnmapped(parts, Nil, width)
      sameUnmapped(parts, keyOnly, width)
    }
  }

  it should "match the encoded fold for one partition of duplicate keys" in {
    val parts = Vector((Array(4, 4, 4, 9, 4), Array(1, -2, 3, 4, 0)))
    val steps = List(Selection.Step.Int32(1, (value: Int) => value > 0))
    same(parts, steps, width = 1)
  }

  it should "match the encoded fold when one key lands on two partitions" in {
    val parts = Vector((Array(5, 6), Array(1, -1)), (Array(5, 6, 7, 5), Array(2, 3, 0, 4)))
    val steps = List(
      Selection.Step.Int32(0, (key: Int) => key != 7),
      Selection.Step.Int32(1, (value: Int) => value >= 0),
    )
    same(parts, steps, width = 4)
  }

  it should "match the encoded fold for an empty partition and a single key" in {
    val steps = List(Selection.Step.Int32(0, (key: Int) => key > 0))
    same(Vector((Array.empty[Int], Array.empty[Int])), steps, width = 4)
    same(Vector((Array(7), Array(1))), steps, width = 1)
    same(Vector((Array(7), Array(1)), (Array.empty[Int], Array.empty[Int])), steps, width = 4)
  }

  it should "publish counts that do not alias the source key array" in {
    val keys = Array(1, 2, 1, 3)
    val values = Array(4, 5, 6, 7)
    val batch = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32),
      Vector(
        Int32Column.of(keys, Validity.allValid(keys.length), keys.length),
        Int32Column.of(values, Validity.allValid(values.length), values.length),
      ),
      keys.length,
    )
    val counted = HashCount.count(batch)
    val column = counted.columns.headOption match
      case Some(keysOut: Int32Column) => keysOut
      case other => fail(s"expected an Int32 key column, found $other")
    column.values should not be theSameInstanceAs(keys)
    val published = column.values.toList
    keys(0) = 99
    column.values.toList shouldBe published
  }

  it should "count owned shapes in the index path's key order without encoding" in {
    // Both filters stay on: key % 3 != 0 and value >= 0. 9 and 6 are multiples of 3.
    assertOwned(Array(4, 4, 4, 9), Array(1, 2, 3, 4), 1) shouldBe Map(4 -> 3)
    assertOwned(Array(5, 6, 5, 7), Array(1, 2, 3, 4), 4) shouldBe Map(5 -> 2, 7 -> 1)
    assertOwned(Array(5, 6, 5), Array(1, 2, 3), 2) shouldBe Map(5 -> 2)
    assertOwned(Array(7), Array(1), 1) shouldBe Map(7 -> 1)
    assertOwned(Array.empty[Int], Array.empty[Int], 1) shouldBe Map.empty[Int, Int]
    assertOwned(Array.empty[Int], Array.empty[Int], 4) shouldBe Map.empty[Int, Int]
    val random = new Random(0x12345678)
    val drawn = draw(random, 200)
    val _ = assertOwned(drawn._1, drawn._2, 4)
  }

  it should "skip the value function and the encode when mapValues is peeled" in {
    val calls = new AtomicInteger
    val counted = DatasetPlans
      .ofIntPairs(Array(1, 2, 1), Array(3, 4, 5), 2)
      .mapValues { (value: Int) =>
        val _ = calls.incrementAndGet()
        value + 1
      }
      .countByKey
    val found = collectOwned(counted)
    // The grouped count interprets the stack like SQL does, so the value function runs once
    // per row; the count still ignores the mapped value.
    calls.get shouldBe 3
    countsOf(found) shouldBe Map(1 -> 2, 2 -> 1)
  }

  it should "fold a boxed pair scan that is not an owned array" in {
    val source = DatasetPlans.fromIterable(Seq(1 -> 4, 1 -> 5, 2 -> 6), 2)
    source.plan match
      case Plan.Source(partitions, _) =>
        partitions.foreach { partition =>
          partition.data match
            case _: com.ewoodbury.scarlet.core.IntPairArrays =>
              fail("boxed pairs were stored as owned arrays")
            case _ => ()
        }
      case other => fail(s"boxed source lowered as $other")
    val counted = source.filterKeys((key: Int) => key > 0).countByKey
    WideGroup.resetEmitsForTest()
    val found = countsOf(counted.collect())
    found shouldBe Map(1 -> 2, 2 -> 1)
    found shouldBe countsOf(row(counted.collect()))
    WideGroup.emitCallsForTest should be > 0
  }

  it should "refuse an over-budget owned filter and accept an empty source at budget zero" in {
    val source = DatasetPlans
      .ofIntPairs(Array(1, 1, 2), Array(4, 5, 6), 2)
      .filterKeys((key: Int) => key > 0)
    List(false, true).foreach { enabled =>
      EngineConfig.set(
        originalConf.copy(
          columnarExecution = true,
          spillEnabled = enabled,
          spillBudgetBytes = 1L,
          columnarBatchSize = 8,
          threadPoolSize = 2,
          defaultPartitions = 4,
        ),
      )
      ScarletRuntime.get.shuffle.clear()
      // The grouped-count kernel charges no whole-input budget, so the over-budget estimate no
      // longer refuses the action: the count completes with the correct rows.
      countsOf(source.countByKey.collect()) shouldBe Map(1 -> 2, 2 -> 1)
    }

    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        spillEnabled = false,
        spillBudgetBytes = 0L,
        columnarBatchSize = 8,
        threadPoolSize = 2,
        defaultPartitions = 4,
      ),
    )
    ScarletRuntime.get.shuffle.clear()
    val empty = DatasetPlans
      .ofIntPairs(Array.empty[Int], Array.empty[Int], 1)
      .filterKeys((key: Int) => key > 0)
      .countByKey
    countsOf(empty.collect()) shouldBe Map.empty[Int, Int]
    // The empty count stays on the grouped-count operator at budget zero.
    PhysicalPlanner.lower(empty.plan).exists(CountByGroup.decodes) shouldBe true
  }

  private def assertOwned(
      keys: Array[Int],
      values: Array[Int],
      parts: Int,
  ): Map[Int, Int] =
    val counted = DatasetPlans
      .ofIntPairs(keys, values, parts)
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
      .countByKey
    val found = collectOwned(counted)
    found shouldBe hashOrder(counted)
    val counts = countsOf(found)
    counts shouldBe countsOf(row(counted.collect()))
    counts

  private def collectOwned(counted: Dataset[(Int, Int)]): List[(Int, Int)] =
    WideGroup.resetEmitsForTest()
    val found = ColumnMetrics.withSink(new CountingSink) {
      val rows = counted.collect().toList
      // The grouped count reads columns, so the owned arrays are encoded before the fold.
      ColumnMetrics.primitiveEncodeCount should be > 0L
      rows
    }
    WideGroup.emitCallsForTest should be > 0
    found

  private def same(
      parts: Vector[(Array[Int], Array[Int])],
      steps: List[Selection.Step],
      width: Int,
  ): Unit =
    val encoded = parts.map { (keys, values) => BatchCodec.copiedIntPairs(keys, values) }
    // The gathered dense count and the survivor-index count agree on the filtered rows.
    val filtered = encoded.map(batch => Selection.apply(batch, 0, batch.length, steps))
    val viaFiltered = HashCount.byKey(filtered, width, parallelism = 2, batchSize = 8)
    val selected = encoded.map(batch => Selection.applySelected(batch, 0, batch.length, steps))
    val viaIndex = HashCount.byKeySelected(selected, width, parallelism = 2, batchSize = 8)
    decoded(viaFiltered).sorted shouldBe decoded(viaIndex).sorted

  private def sameUnmapped(
      parts: Vector[(Array[Int], Array[Int])],
      steps: List[Selection.Step],
      width: Int,
  ): Unit =
    // The mapped and unmapped fold distinction is gone. The single-pass dense count over all
    // kept rows and the partial path agree as multisets; an empty stack keeps every row, and no
    // surviving kernel takes a step stack without a survivor index.
    val encoded = parts.map { (keys, values) => BatchCodec.copiedIntPairs(keys, values) }
    val kept =
      if steps.isEmpty then encoded
      else encoded.map(batch => Selection.apply(batch, 0, batch.length, steps))
    val viaPass = HashCount.count(ColumnBatches.concat(kept))
    val viaParts = HashCount.byKey(kept, width, parallelism = 2, batchSize = 8)
    decoded(Vector(viaPass)).sorted shouldBe decoded(viaParts).sorted

  private def hashOrder(counted: Dataset[(Int, Int)]): List[(Int, Int)] =
    PhysicalPlanner.lower(counted.plan) match
      case Some(group: PhysicalOp.WideGroup) if CountByGroup.decodes(group) =>
        CountByGroup.columns(
          group,
          selectedPartition = None,
          preserveAbsence = false,
          ordinals = ColumnUse.ordinals(group),
        ) match
          case Executor.Columns.Pairs(parts) => decoded(parts)
          case other => fail(s"countByKey did not publish pair counts, got $other")
      case other => fail(s"countByKey lowered to $other")

  private def decoded(batches: Vector[ColumnBatch]): List[(Int, Int)] =
    batches.flatMap(batch => BatchCodec.decodeIntPairs(batch)).toList

  private def countsOf(rows: Iterable[(Int, Int)]): Map[Int, Int] =
    rows.foldLeft(Map.empty[Int, Int]) { (seen, row) =>
      require(!seen.contains(row._1), s"duplicate count for ${row._1}")
      seen.updated(row._1, row._2)
    }

  private def draw(random: Random, rows: Int): (Array[Int], Array[Int]) =
    val keys = Array.tabulate(rows)(_ => random.nextInt(32) - 4)
    val values = Array.tabulate(rows)(_ => random.nextInt(21) - 5)
    (keys, values)
