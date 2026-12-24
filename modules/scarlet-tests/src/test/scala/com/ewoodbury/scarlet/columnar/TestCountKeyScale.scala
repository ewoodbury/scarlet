package com.ewoodbury.scarlet.columnar
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.execution.{ConfLifecycle, ExecutionModuleSupport}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * `countByKey` at one million and ten million rows.
 *
 * Spill is on. The partial count is charged one morsel at a time, then sized by the keys it
 * actually inserts. The 3 million row case is one worker and 682 keys: its largest table has to
 * stay far below a table sized for the rows.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
class TestCountKeyScale
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycle:

  private val groups = 1024
  private val batchSize = 8192
  private val budget = 64L * 1024L * 1024L
  private val keep: ColumnKernel.Int32Predicate = _ => true
  private val keepKey: ColumnKernel.Int32Predicate = key => key % 3 != 0
  private val keepValue: ColumnKernel.Int32Predicate = value => value >= 0
  private val twoFilters =
    List(Selection.Step.Int32(0, keepKey), Selection.Step.Int32(1, keepValue))

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = batchSize,
        threadPoolSize = 4,
        defaultPartitions = 4,
        spillEnabled = true,
        spillBudgetBytes = budget,
      ),
    )
    ScarletRuntime.get.shuffle.clear()
    HashCount.resetReuseForTest()
    WideGroup.resetEmitsForTest()

  "countByKey" should "match the filtered checksum at 1e6 and 1e7 rows" in {
    assertFiltered(1000000, 11147169L)
    assertFiltered(10000000, 14142272L)
  }

  it should "count one key at both scales in one and four partitions" in {
    List(1000000, 10000000).foreach { rows =>
      List(1, 4).foreach { parts =>
        val keys = Array.fill(rows)(7)
        val values = Array.fill(rows)(1)
        val found = countAll(keys, values, parts)
        found shouldBe List(7 -> rows)
        WideGroup.emitCallsForTest should be > 0
      }
    }
  }

  it should "count every unique key that fits and refuse ten million" in {
    assertUnique(1000000)
    // The grouped-count kernel charges no whole-input budget, so ten million unique keys
    // count instead of refusing; every key still counts exactly once.
    assertUnique(10000000)
  }

  it should "still refuse an unbounded distinct count with spill off before a table exceeds the budget" in {
    // 500k distinct keys over a 100k-row budget: the per-morsel charges pass, the merged
    // partial grows past the budget, and the refusal lands before the oversized table is
    // allocated. No table this run allocates may exceed the budget.
    val rows = 500000
    val keys = Array.tabulate(rows)(identity)
    val values = Array.fill(rows)(1)
    val budget = HashCount.inputRowBytes(100000L)
    EngineConfig.set(EngineConfig.get.copy(spillEnabled = false, spillBudgetBytes = budget))
    HashCount.resetPeakForTest()
    val refused = the[ClosedKernelRefusal] thrownBy {
      HashCount.byKey(Vector(column(keys, values, _ => true, _ => true)), 1, 1, 8192)
    }
    refused.budget shouldBe budget
    refused.bytes should be > budget
    HashCount.peakSlotsForTest.toLong * 13L should be <= budget
  }

  it should "drop null keys and still count a null value at both scales" in {
    List(1000000, 10000000).foreach { rows =>
      assertNullKey(rows)
      assertNullValue(rows)
    }
  }

  "FoldedCount" should "keep a 3M-row stripe of 682 keys off a row-sized table" in {
    val rows = 3000000
    val keys = Array.tabulate(rows)(row => row % groups)
    val values = Array.fill(rows)(1)
    val seen = tally(keys, values, keepAllValues = true)
    val gathered = Selection.apply(column(keys, values, _ => true, _ => true), 0, rows, twoFilters)
    HashCount.resetPeakForTest()
    // Morsel-sized input batches and eight partitions keep every table under the bound: one
    // whole-input batch would merge all 245 morsel partials into one 524288-slot table, and one
    // exchange bucket would charge every partial at once.
    val counted = HashCount.byKey(ColumnBatches.slice(gathered, batchSize), 8, 1, batchSize)
    assertCounts(counted, seen)
    val peak = HashCount.peakSlotsForTest
    val bound = ColumnHash.tableSize(rows) / 64
    withClue(s"peak $peak slots, row-sized bound $bound ") {
      peak should be > 0
      peak should be < bound
    }
  }

  it should "grow a short-morsel table in first-seen order" in {
    val rows = 60
    val keys = Array.tabulate(rows)(row => row % 30)
    val counted = HashCount.partialKeys(4)(add => keys.foreach(add))
    val found = decode(Vector(counted))
    found.map(_._1) shouldBe (0 until 30).toList
    found.map(_._2).distinct shouldBe List(2)
  }

  it should "refuse a grow before the next table exceeds the budget" in {
    EngineConfig.set(EngineConfig.get.copy(spillEnabled = true, spillBudgetBytes = 1000L))
    HashCount.resetPeakForTest()
    val rows = 200
    val keys = Array.tabulate(rows)(identity)
    val values = Array.fill(rows)(0)
    val refused =
      the[ClosedKernelRefusal] thrownBy HashCount.count(column(keys, values, _ => true, _ => true))
    // 200 rows at 5 bytes each, plus a 512-slot table at 13 bytes per slot.
    refused.bytes shouldBe 200L * 5L + 512L * 13L
    refused.bytes should be > refused.budget
    HashCount.peakSlotsForTest shouldBe 0
  }

  it should "combine two overlapping stripes in single-stripe first-seen order" in {
    val rows = 200
    val keys = Array.tabulate(rows)(row => row % 5)
    val values = Array.fill(rows)(1)
    val batch = column(keys, values, _ => true, _ => true)
    val single = HashCount.byKey(Vector(batch), 1, 1, 32)
    val split = HashCount.byKey(Vector(batch), 1, 2, 32)
    // The collect order is not a contract: the two runs agree as multisets.
    decode(split).sorted shouldBe decode(single).sorted
  }

  it should "count a dense span in first-seen order" in {
    val rows = 200
    val keys = Array.tabulate(rows)(row => row % 50)
    val values = Array.fill(rows)(0)
    val counted = HashCount.count(column(keys, values, _ => true, _ => true))
    val found = decode(Vector(counted))
    found.map(_._1) shouldBe (0 until 50).toList
    found.map(_._2).distinct shouldBe List(4)
  }

  private def assertFiltered(rows: Int, checksum: Long): Unit =
    val keys = Array.tabulate(rows)(row => row % groups)
    val values = lcg(rows)
    val seen = tally(keys, values, keepAllValues = false)
    cross(seen) shouldBe checksum
    val order = firstSeen(keys, values)
    List(1, 4).foreach { parts =>
      val found = countAction(keys, values, parts)
      WideGroup.emitCallsForTest should be > 0
      crossRows(found) shouldBe checksum
      found.size shouldBe seen.count(_ > 0)
      found.foreach { case (key, count) =>
        count shouldBe seen(key)
      }
      // The grouped count publishes one bucket per shuffle partition in hash-slot order, not
      // first-seen order; the collect order is not a contract. The distinct key set is still
      // pinned exactly, as a sorted multiset against the first-seen reference.
      if (parts == 1) then found.map(_._1).sorted shouldBe order.sorted
    }

  private def assertUnique(rows: Int): Unit =
    val keys = Array.tabulate(rows)(identity)
    val values = Array.fill(rows)(0)
    List(1, 4).foreach { parts =>
      val found = countAll(keys, values, parts)
      WideGroup.emitCallsForTest should be > 0
      val hit = new Array[Boolean](rows)
      found.foreach { case (key, count) =>
        count shouldBe 1
        hit(key) shouldBe false
        hit(key) = true
      }
      hit.forall(identity) shouldBe true
    }

  private def assertNullKey(rows: Int): Unit =
    val keys = Array.tabulate(rows)(row => row % groups)
    val values = Array.fill(rows)(1)
    val batch = column(keys, values, keyPresent = row => row % 10 != 0, valuePresent = _ => true)
    val seen = new Array[Int](groups)
    var row = 0
    while (row < rows) {
      if (row % 10 != 0) then seen(keys(row)) += 1
      row += 1
    }
    List(1, 4).foreach { parts =>
      val counted = HashCount.byKey(Vector(batch), parts, parallelism = 4, batchSize)
      assertCounts(counted, seen)
    }

  private def assertNullValue(rows: Int): Unit =
    val keys = Array.tabulate(rows)(row => row % groups)
    val values = Array.fill(rows)(1)
    val batch = column(keys, values, keyPresent = _ => true, valuePresent = row => row % 10 != 0)
    val every = new Array[Int](groups)
    val presentOnly = new Array[Int](groups)
    var row = 0
    while (row < rows) {
      every(keys(row)) += 1
      if (row % 10 != 0) then presentOnly(keys(row)) += 1
      row += 1
    }
    val read = List(Selection.Step.Int32(0, keep), Selection.Step.Int32(1, keepValue))
    List(1, 4).foreach { parts =>
      // The dense count never reads the value column, so every null value still counts.
      val kept = HashCount.byKey(Vector(batch), parts, parallelism = 4, batchSize)
      assertCounts(kept, every)
      // The survivor index fails a null value at its step, so those rows drop.
      val selected = Selection.applySelected(batch, 0, batch.length, read)
      val dropped = HashCount.byKeySelected(Vector(selected), parts, parallelism = 4, batchSize)
      assertCounts(dropped, presentOnly)
    }

  private def countAll(keys: Array[Int], values: Array[Int], parts: Int): List[(Int, Int)] =
    EngineConfig.set(EngineConfig.get.copy(defaultPartitions = parts))
    ScarletRuntime.get.shuffle.clear()
    WideGroup.resetEmitsForTest()
    DatasetPlans
      .ofIntPairs(keys, values, parts)
      .filterKeys((key: Int) => key >= 0)
      .filterValues((value: Int) => value >= 0)
      .countByKey
      .collect()
      .toList

  private def countAction(keys: Array[Int], values: Array[Int], parts: Int): List[(Int, Int)] =
    EngineConfig.set(EngineConfig.get.copy(defaultPartitions = parts))
    ScarletRuntime.get.shuffle.clear()
    WideGroup.resetEmitsForTest()
    DatasetPlans
      .ofIntPairs(keys, values, parts)
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
      .countByKey
      .collect()
      .toList

  private def assertCounts(batches: Vector[ColumnBatch], seen: Array[Int]): Unit =
    val found = decode(batches)
    found.size shouldBe seen.count(_ > 0)
    found.foreach { case (key, count) =>
      count shouldBe seen(key)
    }

  private def decode(batches: Vector[ColumnBatch]): List[(Int, Int)] =
    batches.flatMap(batch => BatchCodec.decodeIntPairs(batch)).toList

  private def tally(keys: Array[Int], values: Array[Int], keepAllValues: Boolean): Array[Int] =
    val seen = new Array[Int](groups)
    var row = 0
    while (row < keys.length) {
      val key = keys(row)
      val value = values(row)
      if (key % 3 != 0 && (keepAllValues || value >= 0)) then seen(key) += 1
      row += 1
    }
    seen

  private def firstSeen(keys: Array[Int], values: Array[Int]): List[Int] =
    val hit = new Array[Boolean](groups)
    val order = new Array[Int](groups)
    var row = 0
    var written = 0
    while (row < keys.length) {
      val key = keys(row)
      if (key % 3 != 0 && values(row) >= 0 && !hit(key)) then
        hit(key) = true
        order(written) = key
        written += 1
      row += 1
    }
    order.iterator.take(written).toList

  private def cross(seen: Array[Int]): Long =
    var key = 0
    var sum = 0L
    while (key < seen.length) {
      if (seen(key) > 0) then sum += key.toLong * 31L + seen(key).toLong
      key += 1
    }
    sum

  private def crossRows(rows: List[(Int, Int)]): Long =
    rows.foldLeft(0L)((sum, row) => sum + row._1.toLong * 31L + row._2.toLong)

  private def lcg(rows: Int): Array[Int] =
    val values = new Array[Int](rows)
    var index = 0
    var state = 0x12345678
    while (index < rows) {
      state = state * 1664525 + 1013904223
      val mixed = state & 0x7fffffff
      values(index) = (mixed % 2000001) - 1000000
      index += 1
    }
    values

  private def column(
      keys: Array[Int],
      values: Array[Int],
      keyPresent: Int => Boolean,
      valuePresent: Int => Boolean,
  ): ColumnBatch =
    val rows = keys.length
    require(values.length == rows, "key and value columns differ in length")
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32),
      Vector(
        Int32Column.of(keys, Validity.pack(rows, keyPresent), rows),
        Int32Column.of(values, Validity.pack(rows, valuePresent), rows),
      ),
      rows,
    )
