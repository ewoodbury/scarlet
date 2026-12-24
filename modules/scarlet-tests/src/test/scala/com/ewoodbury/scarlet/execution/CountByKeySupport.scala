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

/** Checks shared by [[TestCountByKey]]. */
trait CountByKeySupport extends AnyFlatSpec with Matchers with IntPairSources:
  /**
   * The typed count lowers to the SQL grouped-count operator, the kernel runs, and the result is
   * the multiset `expected` on both engines. Collect order is not a contract: the grouped count
   * publishes one batch per shuffle bucket, so these checks compare multisets, and the order pin
   * below compares the collect against the same kernel run directly.
   */
  protected def assertGrouped(
      filtered: Dataset[(Int, Int)],
      expected: Map[Int, Int],
  ): Unit =
    val counted = filtered.countByKey
    groupsOf(counted.plan) shouldBe true
    WideGroup.resetEmitsForTest()
    val found = counted.collect().toList
    WideGroup.emitCallsForTest should be > 0
    found shouldBe groupedCounted(counted)
    countsOf(found) shouldBe expected
    countsOf(found) shouldBe countsOf(row(counted.collect()))

  /** True when the plan lowers to the grouped-count operator the typed count bridges onto. */
  protected def groupsOf(plan: Plan[?]): Boolean =
    PhysicalPlanner.lower(plan) match
      case Some(op) => CountByGroup.decodes(op)
      case None => false

  /** The count batches the grouped-count kernel publishes over the plan's own stack. */
  protected def groupedCounted(counted: Dataset[(Int, Int)]): List[(Int, Int)] =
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
      case other => fail(s"countByKey did not lower to the grouped count, got $other")

  /**
   * The rows `steps` keep, gathered into dense batches per input batch, then exchanged on the key.
   * This is the dense counterpart of [[HashCount.byKeySelected]]: a survivor index is built once
   * per morsel, and the count itself reads gathered columns.
   */
  protected def denseCount(
      batches: Vector[ColumnBatch],
      steps: List[Selection.Step],
      partitions: Int,
      batchSize: Int,
  ): Vector[ColumnBatch] =
    val gathered = batches.map(batch => Selection.apply(batch, 0, batch.length, steps))
    HashCount.byKey(gathered, partitions, parallelism = 2, batchSize)

  /**
   * The gathered dense count and the survivor-index count agree as multisets. Collect order is not
   * a contract: both paths publish one batch per partition in hash-bucket order.
   */
  protected def assertSameCounts(
      batches: Vector[ColumnBatch],
      steps: List[Selection.Step],
      partitions: Int,
      batchSize: Int,
  ): Unit =
    val dense = denseCount(batches, steps, partitions, batchSize)
    val selected = batches.map(batch => assembled(batch, steps, batchSize))
    val viaHash = HashCount.byKeySelected(selected, partitions, parallelism = 2, batchSize)
    decoded(dense).sorted shouldBe decoded(viaHash).sorted

  protected def assembled(
      batch: ColumnBatch,
      steps: List[Selection.Step],
      batchSize: Int,
  ): Selected =
    val morsels = Morsels.of(batch, batchSize).map { morsel =>
      Selection.applySelected(morsel.batch, morsel.start, morsel.length, steps)
    }
    val rows = new Array[Int](batch.length)
    val total = morsels.foldLeft(0) { (written, morsel) =>
      System.arraycopy(morsel.rows, 0, rows, written, morsel.count)
      written + morsel.count
    }
    Selected(batch, rows, total)

  protected def decoded(batches: Vector[ColumnBatch]): List[(Int, Int)] =
    batches.flatMap(batch => BatchCodec.decodeIntPairs(batch)).toList

  /**
   * Linear congruential values. The pinned checksum is `(key * 31) xor count`, folded in key
   * order.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  protected def benchValues(rows: Int): Array[Int] =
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

  protected def nonNegative(value: Any): Boolean = value match
    case found: Int => found >= 0
    case _ => false

  /**
   * Named erasure boundary. A present pair witnesses the column, and a later null key stays
   * absent. `countByKey` drops that key.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.Null",
    ),
  )
  protected def nullKeySource(): Dataset[(Any, Any)] =
    def cell(key: Any, value: Any): (Any, Any) = (key, value)
    DatasetPlans(
      Plan.Source(
        Seq(
          Partition(Seq(cell(1, 4), cell(null, 9), cell(1, 5), cell(2, -1))),
          Partition(Seq(cell(2, 6), cell(null, 8))),
        ),
      ),
    )

  /**
   * A present pair witnesses the column. Later null keys stay absent and are dropped. The value
   * filter keeps non-negative ints.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  protected def nullKeyCounts(): Map[Int, Int] =
    val nullable = nullKeySource().filterValues(nonNegative).countByKey
    val found = anyCounts(nullable.collect())
    found shouldBe anyCounts(row(nullable.collect()))
    found

  /** Named erasure boundary. The boxed key is an `Int` once the null keys have been dropped. */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Any"))
  protected def anyCounts(rows: Iterable[(Any, Int)]): Map[Int, Int] =
    countsOf(rows.map { case (key, count) => (key.asInstanceOf[Int], count) })

  protected def assertInt(source: Dataset[(Int, Int)], expected: Map[Int, Int]): Unit =
    val counted = source.countByKey
    assertColumnar(counted.plan, "WideGroup(Scan)")
    val found = countsOf(counted.collect())
    found shouldBe countsOf(row(counted.collect()))
    found shouldBe expected
    counted.count() shouldBe expected.size.toLong

  protected def assertString(
      source: Dataset[(String, Int)],
      expected: Map[String, Int],
  ): Unit =
    val counted = source.countByKey
    val lowered = PhysicalPlanner.lower(counted.plan)
    lowered.map(_.shape) shouldBe Some("CountByKey(Exchange(Scan))")
    lowered.map(_.kind) shouldBe Some(PhysicalOp.Kind.StringPairs)
    PhysicalPlanner.partitioning(counted.plan).map(_.layout) shouldBe Some(
      Layout.StringPair(EngineConfig.get.columnarBatchSize),
    )
    val found = countsOf(counted.collect())
    found shouldBe countsOf(row(counted.collect()))
    found shouldBe expected

  protected def assertLong(source: Dataset[(Long, Long)], expected: Map[Long, Int]): Unit =
    val counted = source.countByKey
    val lowered = PhysicalPlanner.lower(counted.plan)
    lowered.map(_.shape) shouldBe Some("WideGroup(Scan)")
    // The grouped-count node carries the wide kind; the long-specific statement is that the
    // bridge publishes its keys as Int64, which the collect below decodes as long keys.
    lowered.map(CountByGroup.longKeyed) shouldBe Some(true)
    PhysicalPlanner.partitioning(counted.plan).map(_.layout) shouldBe Some(
      Layout.Columnar(EngineConfig.get.columnarBatchSize),
    )
    val found = counted.collect().toList
    found should contain theSameElementsAs row(counted.collect().toList)
    countsOf(found) shouldBe expected
    countsOf(found) shouldBe countsOf(row(counted.collect()))

  protected def assertColumnar(plan: Plan[?], shape: String): Unit =
    PhysicalPlanner.lower(plan).map(_.shape) shouldBe Some(shape)
    PhysicalPlanner.partitioning(plan).map(_.layout) shouldBe Some(
      Layout.Columnar(EngineConfig.get.columnarBatchSize),
    )

  protected def countsOf[K](rows: Iterable[(K, Int)]): Map[K, Int] =
    rows.foldLeft(Map.empty[K, Int]) { (seen, row) =>
      require(!seen.contains(row._1), s"duplicate count for ${row._1}")
      seen.updated(row._1, row._2)
    }

  protected def kernelCounts(batches: Vector[ColumnBatch]): Map[Int, Int] =
    countsOf(batches.flatMap(batch => BatchCodec.decodeIntPairs(batch)))

  protected def intPairs(
      keys: Array[Int],
      values: Array[Int],
      keyPresent: Int => Boolean = _ => true,
      valuePresent: Int => Boolean = _ => true,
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

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Null"))
  protected def lateNullSource(): Dataset[(Any, Any)] =
    DatasetPlans(
      Plan.Source(Seq(Partition(Seq[(Any, Any)]((1, 2), (1, null), (2, 3))))),
    )

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
  protected def lateNullCounts(): Map[Int, Int] =
    require(lateNullKept(), "late-null source unboxed the null value")
    val counted = lateNullSource().countByKey
    require(PhysicalPlanner.lower(counted.plan).nonEmpty, "late-null source did not lower")
    require(TypedActs.tryRun(counted.plan).nonEmpty, "late-null count left the column path")
    counted.collect().map { case (key, value) => (key.asInstanceOf[Int], value) }.toMap

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Equals",
    ),
  )
  protected def lateNullOneFilterCounts(): Map[Int, Int] =
    val counted = lateNullSource().filterKeys { (key: Any) =>
      key match
        case found: Int => found == 1
        case _ => false
    }.countByKey
    require(
      PhysicalPlanner.lower(counted.plan).nonEmpty,
      "one-filter late-null source did not lower",
    )
    require(
      TypedActs.tryRun(counted.plan).nonEmpty,
      "one-filter late-null count left the column path",
    )
    counted.collect().map { case (key, value) => (key.asInstanceOf[Int], value) }.toMap

  protected def lateNullKept(): Boolean =
    val plan = lateNullSource().plan
    val op = PhysicalPlanner.lower(plan).getOrElse(fail("late-null source did not lower"))
    RunNarrow.pairsOf(RunColumns.interpret(op)).exists { batch =>
      val values = batch.columns.lift(1) match
        case Some(column: Int32Column) => column
        case other => fail(s"expected an Int32 value column, got $other")
      (0 until batch.length).exists(row => !values.isValid(row) && values.values(row) == 0)
    }

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
  protected def lateNullRowCounts(): Map[Int, Int] =
    lateNullSource().countByKey
      .collect()
      .map { case (key, value) =>
        (key.asInstanceOf[Int], value)
      }
      .toMap

  /** Named erasure boundary. `Tuple2` keeps a null `Integer`; `(String, Int)` would unbox it. */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"))
  protected def stringPair(key: String, value: java.lang.Integer): (String, Int) =
    Tuple2(key, value).asInstanceOf[(String, Int)]

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  protected def absentInt: java.lang.Integer = null

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"))
  protected def longPair(key: java.lang.Long, value: java.lang.Long): (Long, Long) =
    Tuple2(key, value).asInstanceOf[(Long, Long)]

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  protected def absent: java.lang.Long = null

  protected def longRef(value: Long): java.lang.Long = java.lang.Long.valueOf(value)

  private type LongPairMap = ((Long, Long)) => (Long, Long)

  /**
   * A null key becomes `nullKey`. A present key is incremented. `productElement` keeps a null
   * value, so both paths count it. The row path and the long-pair project call this once per row.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Throw",
    ),
  )
  protected def shiftNullLongKey(calls: AtomicInteger, nullKey: Long): LongPairMap =
    pair => {
      val _ = calls.incrementAndGet()
      val product = pair.asInstanceOf[Product]
      val value = product.productElement(1)
      val key = product.productElement(0) match
        case null => nullKey
        case present: Long => present + 1L
        case other => throw new IllegalArgumentException(s"pair map saw $other")
      Tuple2(Long.box(key), value).asInstanceOf[(Long, Long)]
    }

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  protected def nullLongKeySource(): Dataset[(Long, Long)] =
    def cell(key: Any, value: Long): (Long, Long) =
      Tuple2(key, Long.box(value)).asInstanceOf[(Long, Long)]
    val first = Seq(
      cell(longRef(1L), 4L),
      cell(null, 9L),
      cell(longRef(1L), 5L),
      cell(longRef(2L), -1L),
    )
    val second = Seq(cell(longRef(2L), 6L), cell(null, 8L))
    DatasetPlans(Plan.Source(Seq(Partition(first), Partition(second))))

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  protected def nullLongValueSource(): Dataset[(Long, Long)] =
    def cell(key: Long, value: Any): (Long, Long) =
      Tuple2(Long.box(key), value).asInstanceOf[(Long, Long)]
    DatasetPlans(Plan.Source(Seq(Partition(Seq(cell(4L, longRef(4L)), cell(1L, null))))))

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  protected def nullKey(value: Int): (String, Int) = (null: String) -> value

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  protected def nullValue(key: Int): (Int, String) = key -> (null: String)

  /**
   * Low 14 bits of [[com.ewoodbury.scarlet.columnar.internal.ColumnHash.mix]] for a 16384-slot
   * table.
   */
  protected def mixSlot(key: Int): Int =
    val first = (key ^ (key >>> 16)) * 0x7feb352d
    val second = (first ^ (first >>> 15)) * 0x846ca68b
    (second ^ (second >>> 16)) & 16383
