package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Result pins for a typed `countByKey` over int and long pair columns, whatever kernel counts it:
 * the same multiset of `(key, count)` as a reference, the same multiset as the row path, a null
 * key dropped, a null value counted, one and four partitions, empty input, and the `mapIntKey`,
 * `filterKeys`, and `filterValues` stacks between the source and the count. These tests assert no
 * route, so they hold on either side of the move to the SQL grouped count path.
 */
class TestCountByGroupResult extends CountByKeySupport with BeforeAndAfterEach with ConfLifecycle:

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

  private val rows = 400
  private val keys = Array.tabulate(rows)(row => row % 200)
  private val values = Array.tabulate(rows)(row => if (row % 7 == 0) then -row else row)

  private def ints: Dataset[(Int, Int)] =
    DatasetPlans.ofIntPairs(keys, values, 4)

  private def filtered: Dataset[(Int, Int)] =
    ints
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)

  private def keepKey(pair: (Int, Int)): Boolean = pair._1 % 3 != 0

  private def keepValue(pair: (Int, Int)): Boolean = pair._2 >= 0

  private def reference(
      keep: ((Int, Int)) => Boolean,
      transform: Int => Int,
  ): Map[Int, Int] =
    keys.indices.foldLeft(Map.empty[Int, Int]) { (seen, row) =>
      val pair = (keys(row), values(row))
      if keep(pair) then
        val key = transform(pair._1)
        seen.updated(key, seen.getOrElse(key, 0) + 1)
      else seen
    }

  private def assertCounted(
      source: Dataset[(Int, Int)],
      expected: Map[Int, Int],
  ): Unit =
    val counted = source.countByKey
    val found = countsOf(counted.collect())
    found shouldBe expected
    found shouldBe countsOf(row(counted.collect()))

  private def assertLongCounted(
      source: Dataset[(Long, Long)],
      expected: Map[Long, Int],
  ): Unit =
    val counted = source.countByKey
    val found = counted.collect().toList
    found should contain theSameElementsAs row(counted.collect().toList)
    countsOf(found) shouldBe expected

  "countByKey" should "count the value-countbykey shape in one and four partitions" in {
    List(1, 4).foreach { parts =>
      val source = DatasetPlans.ofIntPairs(keys, values, parts)
      assertCounted(
        source.filterValues((value: Int) => value >= 0),
        reference(keepValue, identity),
      )
    }
  }

  it should "count the filter-countbykey shape in one and four partitions" in {
    List(1, 4).foreach { parts =>
      val source = DatasetPlans.ofIntPairs(keys, values, parts)
      assertCounted(
        source
          .filterKeys((key: Int) => key % 3 != 0)
          .filterValues((value: Int) => value >= 0),
        reference((pair: (Int, Int)) => keepKey(pair) && keepValue(pair), identity),
      )
    }
  }

  it should "count the filter-keymod shape" in {
    val counted = CrossEngineShapes.keyMod(filtered)
    val found = countsOf(counted.collect())
    found shouldBe reference((pair: (Int, Int)) => keepKey(pair) && keepValue(pair), _ % 100)
    found shouldBe countsOf(row(counted.collect()))
  }

  it should "count under a key filter alone" in {
    assertCounted(ints.filterKeys((key: Int) => key % 3 != 0), reference(keepKey, identity))
  }

  it should "count under one key map" in {
    assertCounted(ints.mapIntKey((key: Int) => key % 100), reference((_, _) => true, _ % 100))
  }

  it should "count a value map without reading the mapped value" in {
    assertCounted(
      ints.mapValues((value: Int) => value + 1),
      reference((_, _) => true, identity),
    )
  }

  it should "count a key map under a value filter" in {
    assertCounted(
      ints.mapIntKey((key: Int) => key % 100).filterValues((value: Int) => value >= 0),
      reference(keepValue, _ % 100),
    )
  }

  it should "drop null keys and count null values on a boxed source" in {
    nullKeyCounts() shouldBe Map(1 -> 2, 2 -> 1)
    lateNullCounts() shouldBe Map(1 -> 2, 2 -> 1)
    lateNullRowCounts() shouldBe Map(1 -> 2, 2 -> 1)
    lateNullOneFilterCounts() shouldBe Map(1 -> 2)
  }

  it should "count an empty source in one and four partitions" in {
    assertCounted(
      DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 1),
      Map.empty[Int, Int],
    )
    assertCounted(
      DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 4),
      Map.empty[Int, Int],
    )
    assertLongCounted(
      DatasetPlans.ofLongPairs(Array.empty[Long], Array.empty[Long], 1),
      Map.empty[Long, Int],
    )
  }

  it should "keep long hash collisions distinct in one and four partitions" in {
    val wide = 1L << 32
    List(1, 4).foreach { parts =>
      assertLongCounted(
        DatasetPlans.ofLongPairs(Array(1L, 1L, 2L, wide), Array(9L, 8L, 7L, 1L), parts),
        Map(1L -> 2, 2L -> 1, wide -> 1),
      )
    }
  }

  it should "drop a null long key and count a null long value" in {
    val source = DatasetPlans.fromIterable(
      Seq(
        longPair(longRef(1L), longRef(2L)),
        longPair(longRef(1L), absent),
        longPair(absent, longRef(3L)),
        longPair(longRef(4L), longRef(5L)),
      ),
      2,
    )
    assertLongCounted(source, Map(1L -> 2, 4L -> 1))
  }

  it should "lower a long-pair filter stack and match the row path" in {
    val source =
      DatasetPlans.ofLongPairs(Array(1L, -2L, 3L, 1L, 4L), Array(1L, 8L, -4L, 5L, 0L), 4)
    assertLongCounted(
      source
        .filterKeys((key: Long) => key > 0L)
        .filterValues((value: Long) => value >= 0L),
      Map(1L -> 2, 4L -> 1),
    )
  }

  it should "complete a ten-million-row filter-countbykey in one and four partitions" in {
    val count = 10000000
    val groups = 1024
    val bigKeys = Array.tabulate(count)(row => row % groups)
    val bigValues = Array.fill(count)(1)
    val source = DatasetPlans
      .ofIntPairs(bigKeys, bigValues, 1)
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
    // Keys below the remainder get one extra row; a key divisible by 3 is filtered out.
    val expected = (0 until groups)
      .filter(key => key % 3 != 0)
      .map(key => key -> (if key < count % groups then count / groups + 1 else count / groups))
      .toMap
    List(1, 4).foreach { parts =>
      EngineConfig.set(
        EngineConfig.get.copy(
          columnarBatchSize = 8192,
          threadPoolSize = 4,
          defaultPartitions = parts,
          spillEnabled = false,
          spillBudgetBytes = 64L * 1024L * 1024L,
        ),
      )
      ScarletRuntime.get.shuffle.clear()
      countsOf(source.countByKey.collect()) shouldBe expected
    }
  }
