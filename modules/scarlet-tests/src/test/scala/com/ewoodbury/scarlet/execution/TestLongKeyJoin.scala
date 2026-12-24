package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.Plan
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.execution.BatchColumns.int64
import com.ewoodbury.scarlet.execution.SuiteFixtures.{absent, longRef, pair}
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * Long inner key join. [[KeyedJoinSuite]] registers the six shared cases; this suite keeps the
 * cases only the long kind has, its key data, and its batch builders.
 */
class TestLongKeyJoin extends KeyedJoinSuite[Long, Long]("long"):

  private val wide = 1L << 32
  private val tripleSchema = Vector(LogicalType.Int64, LogicalType.Int64, LogicalType.Int64)

  override protected def shapePrefix: String = "Long"
  override protected def outerKind: PhysicalOp.Kind = PhysicalOp.Kind.LongOuter
  override protected def resetHashSpill(): Unit = LongHashJoinSpill.resetForTest()
  override protected def hashSpillFiles(): Long = LongHashJoinSpill.filesWrittenForTest
  override protected def innerSmLabel: String = "long inner"

  it should "match the row path when either side is empty" in {
    val empty = DatasetPlans.ofLongPairs(Array.empty[Long], Array.empty[Long], 4)
    val present = DatasetPlans.ofLongPairs(Array(1L, -4L, Long.MinValue), Array(2L, 5L, 7L), 4)
    val noRows = Seq.empty[(Long, (Long, Long))]
    agree(empty.join(present), noRows)
    agree(present.join(empty), noRows)
    agree(empty.join(empty), noRows)
    agree(empty.shuffleHashJoin(present), noRows)
  }

  // The first row is a present pair, so classification witnesses `(Long, Long)` before any null.
  it should "drop a null key on each side" in {
    val left = DatasetPlans.fromIterable(
      Seq(
        pair(longRef(1L), longRef(10L)),
        pair(absent, longRef(99L)),
        pair(longRef(4L), longRef(40L)),
      ),
      4,
    )
    val right = DatasetPlans.fromIterable(
      Seq(
        pair(longRef(1L), longRef(100L)),
        pair(absent, longRef(7L)),
        pair(longRef(4L), longRef(8L)),
      ),
      4,
    )
    val expected = Seq((1L, (10L, 100L)), (4L, (40L, 8L)))
    agree(left.join(right), expected)
  }

  it should "drop a key present on only one side" in {
    val left = DatasetPlans.ofLongPairs(Array(1L, 2L), Array(10L, 20L), 4)
    val right = DatasetPlans.ofLongPairs(Array(1L, 3L), Array(100L, 30L), 4)
    agree(left.join(right), Seq((1L, (10L, 100L))))
  }

  it should "match negative keys and Long.MinValue across four partitions" in {
    val left = DatasetPlans.ofLongPairs(
      Array(Long.MinValue, -4L, -1L, 0L, 7L),
      Array(1L, 2L, 3L, 4L, 5L),
      4,
    )
    val right =
      DatasetPlans.ofLongPairs(Array(Long.MinValue, -4L, -1L, 8L), Array(10L, 20L, 30L, 80L), 4)
    val expected = Seq(
      (Long.MinValue, (1L, 10L)),
      (-4L, (2L, 20L)),
      (-1L, (3L, 30L)),
    )
    val joined = left.shuffleHashJoin(right)
    agree(joined, expected)
    val parts = tripleBatches(joined.plan)
    parts.length shouldBe 4
    parts.zipWithIndex.foreach { (batch, index) =>
      assertPresent(batch)
      val keys = int64(batch, 0)
      (0 until batch.length).foreach { row =>
        Math.floorMod(java.lang.Long.hashCode(keys.values(row)), parts.length) shouldBe index
      }
    }
    Math.floorMod(java.lang.Long.hashCode(Long.MinValue), 4) shouldBe 0
  }

  it should "keep distinct keys that share a hash code in one partition" in {
    java.lang.Long.hashCode(1L) shouldBe java.lang.Long.hashCode(wide)
    val left = DatasetPlans.ofLongPairs(Array(1L, wide, 2L), Array(10L, 11L, 20L), 4)
    val right = DatasetPlans.ofLongPairs(Array(1L, wide, wide), Array(100L, 200L, 201L), 4)
    val expected = Seq(
      (1L, (10L, 100L)),
      (wide, (11L, 200L)),
      (wide, (11L, 201L)),
    )
    val joined = left.shuffleHashJoin(right)
    agree(joined, expected)
    val parts = tripleBatches(joined.plan)
    parts.length shouldBe 4
    val home = Math.floorMod(java.lang.Long.hashCode(1L), 4)
    val matched = parts.lift(home).getOrElse(fail("missing partition"))
    BatchCodec.decodeLongTriples(matched).map(_._1).distinct.sorted shouldBe Seq(1L, wide).sorted
    parts.zipWithIndex.foreach { (batch, index) =>
      if (index != home) then BatchCodec.decodeLongTriples(batch).map(_._1) should not contain wide
    }
  }

  it should "report the hash layout and keep take on the row path" in {
    val left = DatasetPlans.ofLongPairs(Array(1L, -4L), Array(10L, 20L), 2)
    val right = DatasetPlans.ofLongPairs(Array(1L, 3L), Array(100L, 30L), 2)
    val joined = left.join(right)
    val hinted = left.shuffleHashJoin(right)
    val layout = Layout.Columnar(EngineConfig.get.columnarBatchSize)
    val info = PartitioningInfo(
      Distribution.Hash(4, PartitioningInfo.RowKeyOrdinals),
      OrderingTag.Unsorted,
      layout,
    )
    PhysicalPlanner.partitioning(hinted.plan) shouldBe Some(info)
    PhysicalPlanner.lower(joined.plan).map(_.shape) shouldBe Some(
      "LongBroadcastJoin(Scan, Scan)",
    )
    PhysicalPlanner.lower(hinted.plan).map(_.shape) shouldBe Some(
      "LongHashJoin(Exchange(Scan), Exchange(Scan))",
    )
    PhysicalPlanner.lower(joined.plan).map(_.kind) shouldBe Some(PhysicalOp.Kind.LongTriples)
    TypedActs.tryTake(joined.plan, 1).shouldBeEmpty
    TypedActs.tryTake(hinted.plan, 1).shouldBeEmpty
    joined.take(1) shouldBe row(joined.take(1))
    tripleBatches(joined.plan).foreach(assertPresent)
  }

  // The first row of each source is a present pair, so classification witnesses (Long, Long).
  // Each null value is a later row and shares its key with the other side.
  it should "keep a matched null value" in {
    val left = DatasetPlans.fromIterable(
      Seq(
        pair(longRef(1L), longRef(10L)),
        pair(longRef(2L), absent),
      ),
      1,
    )
    val right = DatasetPlans.fromIterable(
      Seq(
        pair(longRef(2L), longRef(20L)),
        pair(longRef(1L), absent),
      ),
      1,
    )
    val joined = left.join(right)
    joined.plan match
      case Plan.RelOp(
            _,
            Vector(Plan.Source(_, leftDescriptor), Plan.Source(_, rightDescriptor)),
          ) =>
        leftDescriptor shouldBe Plan.SourceDescriptor.Unknown
        rightDescriptor shouldBe Plan.SourceDescriptor.Unknown
      case other => fail(s"expected an unknown-descriptor join, got $other")
    PhysicalPlanner.lower(joined.plan).map(_.shape) shouldBe Some(
      "LongBroadcastJoin(Scan, Scan)",
    )
    TypedActs.tryRun(joined.plan).isDefined shouldBe true
    val expected = Seq(
      (1L, pair(longRef(10L), absent)),
      (2L, pair(absent, longRef(20L))),
    )
    val collected = joined.collect().toList
    collected should contain theSameElementsAs expected
    collected should contain theSameElementsAs row(joined.collect().toList)
  }

  // --- shared-case data ------------------------------------------------------------------

  override protected def duplicateLeft: Dataset[(Long, Long)] =
    DatasetPlans.ofLongPairs(Array(1L, 1L, 2L), Array(10L, 11L, 20L), 4)
  override protected def duplicateRight: Dataset[(Long, Long)] =
    DatasetPlans.ofLongPairs(Array(1L, 1L, 3L), Array(100L, 101L, 30L), 4)
  override protected def duplicateExpected: Iterable[Product] =
    Seq(
      (1L, (10L, 100L)),
      (1L, (10L, 101L)),
      (1L, (11L, 100L)),
      (1L, (11L, 101L)),
    )

  override protected def broadcastEmptyPairs(width: Int): Dataset[(Long, Long)] =
    DatasetPlans.ofLongPairs(Array.empty[Long], Array.empty[Long], width)
  override protected def broadcastPresentPairs(width: Int): Dataset[(Long, Long)] =
    DatasetPlans.ofLongPairs(Array(1L, -4L, Long.MinValue), Array(2L, 5L, 7L), width)
  override protected def broadcastDuplicatesLeft(width: Int): Dataset[(Long, Long)] =
    DatasetPlans.ofLongPairs(Array(1L, 1L, 2L), Array(10L, 11L, 20L), width)
  override protected def broadcastDuplicatesRight(width: Int): Dataset[(Long, Long)] =
    DatasetPlans.ofLongPairs(Array(1L, 1L, 3L), Array(100L, 101L, 30L), width)
  override protected def broadcastDuplicatesExpected: Iterable[Product] = duplicateExpected
  override protected def broadcastNullKeysLeft(width: Int): Dataset[(Long, Long)] =
    DatasetPlans.fromIterable(
      Seq(
        pair(longRef(1L), longRef(10L)),
        pair(absent, longRef(99L)),
        pair(longRef(4L), longRef(40L)),
      ),
      width,
    )
  override protected def broadcastNullKeysRight(width: Int): Dataset[(Long, Long)] =
    DatasetPlans.fromIterable(
      Seq(
        pair(longRef(1L), longRef(100L)),
        pair(absent, longRef(7L)),
        pair(longRef(4L), longRef(8L)),
      ),
      width,
    )
  override protected def broadcastNullKeysExpected: Iterable[Product] =
    Seq((1L, (10L, 100L)), (4L, (40L, 8L)))

  override protected def broadcastNullValues(width: Int): Unit =
    val nullValuesLeft = DatasetPlans.fromIterable(
      Seq(
        pair(longRef(1L), longRef(10L)),
        pair(longRef(2L), absent),
      ),
      width,
    )
    val nullValuesRight = DatasetPlans.fromIterable(
      Seq(
        pair(longRef(2L), longRef(20L)),
        pair(longRef(1L), absent),
      ),
      width,
    )
    val nullValues = Seq(
      (1L, pair(longRef(10L), absent)),
      (2L, pair(absent, longRef(20L))),
    )
    val joined = nullValuesLeft.broadcastJoin(nullValuesRight)
    val collected = joined.collect().toList
    collected should contain theSameElementsAs nullValues
    collected should contain theSameElementsAs row(joined.collect().toList)
    tripleBatches(joined.plan).length shouldBe width

  override protected def lowerLeft: Dataset[(Long, Long)] =
    DatasetPlans.ofLongPairs(Array(1L, 2L), Array(10L, 20L), 4)
  override protected def lowerRight: Dataset[(Long, Long)] =
    DatasetPlans.ofLongPairs(Array(1L, 3L), Array(100L, 30L), 4)

  override protected def budgetLeft: Dataset[(Long, Long)] =
    DatasetPlans.ofLongPairs(Array(1L, 2L), Array(10L, 20L), 1)
  override protected def budgetRight: Dataset[(Long, Long)] =
    DatasetPlans.ofLongPairs(Array(1L, 1L, 3L), Array(100L, 101L, 30L), 1)
  override protected def budgetEstimate: (Int, Long) = (3, LongHashJoin.retainedBuildBytes(3))

  override protected def hashOuterLeft: Dataset[(Long, Long)] =
    DatasetPlans.ofLongPairs(Array(1L, 2L), Array(10L, 20L), 4)
  override protected def hashOuterRight: Dataset[(Long, Long)] =
    DatasetPlans.ofLongPairs(Array(1L, 3L), Array(100L, 30L), 4)

  // --- agree hooks and helpers ------------------------------------------------------------

  override protected def agree(
      joined: Dataset[Row],
      expected: Iterable[Product],
  ): Unit =
    val columnar = joined.collect().toList
    columnar should contain theSameElementsAs expected
    columnar should contain theSameElementsAs row(joined.collect().toList)
    val parts = tripleBatches(joined.plan)
    parts.length shouldBe 4
    parts.foreach(assertPresent)

  override protected def tripleBatches(plan: Plan[?]): Vector[ColumnBatch] =
    val lowered =
      PhysicalPlanner.lower(plan).getOrElse(fail(s"expected a lowered plan, got $plan"))
    RunColumns.interpret(lowered) match
      case Executor.Columns.LongTriples(parts) => parts
      case other => fail(s"expected long triples, got $other")

  private def assertPresent(batch: ColumnBatch): Unit =
    batch.schema shouldBe tripleSchema
    val decoded = BatchCodec.decodeLongTriples(batch)
    decoded.length shouldBe batch.length
    (0 until 3).foreach { ordinal =>
      val column = int64(batch, ordinal)
      (0 until batch.length).foreach(row => column.isValid(row) shouldBe true)
    }
