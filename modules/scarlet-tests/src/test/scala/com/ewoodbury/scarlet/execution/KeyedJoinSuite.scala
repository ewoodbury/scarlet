package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Plan, TypedJoin}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * The long and string inner key join suites share their conf lifecycle and the six cases that
 * check the same thing for both kinds: the cartesian product of duplicate keys, the broadcast hint
 * row path, the broadcast-hint lowering, the over-budget broadcast build, the broadcast hint on an
 * outer join, and the inner sort-merge lowering with unhinted outer joins on the hash node. Each
 * case is registered once here in [[OuterColumnarSuite]] setup. Per-kind differences are abstract
 * members: the shape prefix and the outer kind, the spill counters, the case data and builders,
 * the agree tail, and the triples extraction. Cases that differ in what they check stay in their
 * suite.
 */
abstract class KeyedJoinSuite[K, V](joinName: String)
    extends OuterColumnarSuite(joinName)
    with RowPathSupport:

  /** One published join row: the key and the left and right values. */
  protected type Row = (K, (V, V))

  /** The suite's subject, e.g. "long inner join". */
  protected def suiteLabel: String = s"$joinName inner join"

  /** The node-name prefix of a lowered shape, e.g. "Long". */
  protected def shapePrefix: String

  override protected def runningConf: EngineConfig =
    originalConf.copy(columnarExecution = true, defaultPartitions = 4)

  override def beforeEach(): Unit =
    super.beforeEach()
    ScarletRuntime.get.shuffle.clear()

  // --- per-kind members -------------------------------------------------------------

  /** The kind the unhinted outer join lowers to. */
  protected def outerKind: PhysicalOp.Kind

  /** The suite's hash-join spill counters. */
  protected def resetHashSpill(): Unit
  protected def hashSpillFiles(): Long

  /** The suite's agree tail: partition placement and presentness of one published result. */
  protected def agree(joined: Dataset[Row], expected: Iterable[Product]): Unit

  /** The suite's triples columns of one lowered plan. */
  protected def tripleBatches(plan: Plan[?]): Vector[ColumnBatch]

  /** The cartesian case's inputs and expected rows. */
  protected def duplicateLeft: Dataset[(K, V)]
  protected def duplicateRight: Dataset[(K, V)]
  protected def duplicateExpected: Iterable[Product]

  /** The broadcast-hint case's groups. The accent groups and the null-value block are hooks. */
  protected def broadcastEmptyPairs(width: Int): Dataset[(K, V)]
  protected def broadcastPresentPairs(width: Int): Dataset[(K, V)]
  protected def broadcastDuplicatesLeft(width: Int): Dataset[(K, V)]
  protected def broadcastDuplicatesRight(width: Int): Dataset[(K, V)]
  protected def broadcastDuplicatesExpected: Iterable[Product]
  protected def broadcastNullKeysLeft(width: Int): Dataset[(K, V)]
  protected def broadcastNullKeysRight(width: Int): Dataset[(K, V)]
  protected def broadcastNullKeysExpected: Iterable[Product]
  protected def extraBroadcastGroups(width: Int): Unit = ()
  protected def broadcastNullValues(width: Int): Unit

  /** The broadcast-lowering and outer-hint cases' join inputs. */
  protected def lowerLeft: Dataset[(K, V)]
  protected def lowerRight: Dataset[(K, V)]

  /** The over-budget case's inputs and the rows/estimate its message pins. */
  protected def budgetLeft: Dataset[(K, V)]
  protected def budgetRight: Dataset[(K, V)]
  protected def budgetEstimate: (Int, Long)

  /** The sort-merge case's inputs and its name fragment, e.g. "long inner" or "inner". */
  protected def hashOuterLeft: Dataset[(K, V)]
  protected def hashOuterRight: Dataset[(K, V)]
  protected def innerSmLabel: String

  // --- shared helper ----------------------------------------------------------------

  protected def broadcastAgrees(
      joined: Dataset[Row],
      expected: Iterable[Product],
      width: Int,
  ): Unit =
    val columnar = joined.collect().toList
    columnar should contain theSameElementsAs expected
    columnar should contain theSameElementsAs row(joined.collect().toList)
    tripleBatches(joined.plan).length shouldBe width

  // --- shared cases --------------------------------------------------------------------

  suiteLabel should "emit the cartesian product of duplicate keys" in {
    agree(duplicateLeft.join(duplicateRight), duplicateExpected)
    agree(duplicateLeft.shuffleHashJoin(duplicateRight), duplicateExpected)
  }

  it should "match the row path for an explicit broadcast hint" in {
    Seq(1, 4).foreach { width =>
      // An empty iterable has no witness and stays on the row path. A filter that keeps nothing
      // is an empty side that still lowers.
      val empty = broadcastEmptyPairs(width)
      val present = broadcastPresentPairs(width)
      val noRows = Seq.empty[Row]
      broadcastAgrees(empty.broadcastJoin(present), noRows, width)
      broadcastAgrees(present.broadcastJoin(empty), noRows, width)
      broadcastAgrees(empty.broadcastJoin(empty), noRows, width)
      broadcastAgrees(
        broadcastDuplicatesLeft(width).broadcastJoin(broadcastDuplicatesRight(width)),
        broadcastDuplicatesExpected,
        width,
      )
      broadcastAgrees(
        broadcastNullKeysLeft(width).broadcastJoin(broadcastNullKeysRight(width)),
        broadcastNullKeysExpected,
        width,
      )
      extraBroadcastGroups(width)
      broadcastNullValues(width)
    }
  }

  it should "lower an explicit broadcast hint to a scan join and an absent hint to a shuffle" in {
    val broadcastShape = s"${shapePrefix}BroadcastJoin(Scan, Scan)"
    val broadcast = lowerLeft.broadcastJoin(lowerRight)
    val plain = lowerLeft.join(lowerRight)
    PhysicalPlanner.lower(broadcast.plan).map(_.shape) shouldBe Some(broadcastShape)
    PhysicalPlanner.lower(plain.plan).map(_.shape) shouldBe Some(broadcastShape)
    val lowered =
      PhysicalPlanner.lower(broadcast.plan).getOrElse(fail("broadcast was refused"))
    lowered.shape should not include "Exchange"
    PartitionPreserving.of(lowered) shouldBe Option.empty[Int]
    TypedActs.tryTake(broadcast.plan, 1).shouldBeEmpty
  }

  it should "fail an over-budget broadcast build without a columnar fallback or a spill file" in {
    val left = budgetLeft
    val right = budgetRight
    val (rows, estimate) = budgetEstimate
    estimate should be > 1L
    resetHashSpill()
    EngineConfig.set(EngineConfig.get.copy(broadcastBuildBudgetBytes = estimate - 1L))
    val plan = left.broadcastJoin(right).plan
    val thrown = intercept[IllegalStateException] {
      val _ = TypedActs.tryRun(plan)
    }
    thrown should not be a[ColumnarFallback]
    thrown.getMessage shouldBe
      s"broadcast build table retains about $estimate bytes for $rows rows, " +
      s"above the budget of ${estimate - 1L} bytes"
    hashSpillFiles() shouldBe 0L
    an[IllegalStateException] should be thrownBy left.broadcastJoin(right).collect()
    hashSpillFiles() shouldBe 0L
  }

  it should s"keep a broadcast hint on a $joinName outer join on the same nodes" in {
    val hint = Some(Plan.JoinStrategy.Broadcast)
    val leftOuter =
      DatasetPlans(TypedJoin.leftOuter(lowerLeft.plan, lowerRight.plan, TypedJoin.hint(hint)))
    val rightOuter =
      DatasetPlans(TypedJoin.rightOuter(lowerLeft.plan, lowerRight.plan, TypedJoin.hint(hint)))
    val fullOuter =
      DatasetPlans(TypedJoin.fullOuter(lowerLeft.plan, lowerRight.plan, TypedJoin.hint(hint)))
    PhysicalPlanner.lower(leftOuter.plan).map(_.shape) shouldBe
      Some(s"${shapePrefix}BroadcastLeftOuter(Scan, Scan)")
    PhysicalPlanner.lower(rightOuter.plan).map(_.shape) shouldBe
      Some(s"${shapePrefix}BroadcastRightOuter(Scan, Scan)")
    PhysicalPlanner.lower(fullOuter.plan).map(_.shape) shouldBe
      Some(s"${shapePrefix}BroadcastFullOuter(Scan, Scan)")
    leftOuter.collect().toList should contain theSameElementsAs row(leftOuter.collect().toList)
    rightOuter.collect().toList should contain theSameElementsAs row(rightOuter.collect().toList)
    fullOuter.collect().toList should contain theSameElementsAs row(fullOuter.collect().toList)
  }

  it should s"lower $innerSmLabel sort-merge and keep an unhinted outer join on the hash node" in {
    PhysicalPlanner.lower(hashOuterLeft.sortMergeJoin(hashOuterRight).plan).map(_.shape) shouldBe
      Some(s"${shapePrefix}SortMergeJoin(Exchange(Scan), Exchange(Scan))")
    PhysicalPlanner.lower(hashOuterLeft.join(hashOuterRight).plan).map(_.shape) shouldBe
      Some(s"${shapePrefix}BroadcastJoin(Scan, Scan)")
    PhysicalPlanner.lower(hashOuterLeft.broadcastJoin(hashOuterRight).plan).map(_.shape) shouldBe
      Some(s"${shapePrefix}BroadcastJoin(Scan, Scan)")
    PhysicalPlanner.lower(hashOuterLeft.shuffleHashJoin(hashOuterRight).plan).map(_.shape) shouldBe
      Some(s"${shapePrefix}HashJoin(Exchange(Scan), Exchange(Scan))")
    val leftOuter = hashOuterLeft.leftOuterJoin(hashOuterRight)
    val rightOuter = hashOuterLeft.rightOuterJoin(hashOuterRight)
    val fullOuter = hashOuterLeft.fullOuterJoin(hashOuterRight)
    PhysicalPlanner.lower(leftOuter.plan).map(_.shape) shouldBe
      Some(s"${shapePrefix}HashLeftOuter(Exchange(Scan), Exchange(Scan))")
    PhysicalPlanner.lower(rightOuter.plan).map(_.shape) shouldBe
      Some(s"${shapePrefix}HashRightOuter(Exchange(Scan), Exchange(Scan))")
    PhysicalPlanner.lower(fullOuter.plan).map(_.shape) shouldBe
      Some(s"${shapePrefix}HashFullOuter(Exchange(Scan), Exchange(Scan))")
    PhysicalPlanner.lower(leftOuter.plan).map(_.kind) shouldBe Some(outerKind)
    TypedActs.tryRun(leftOuter.plan).isDefined shouldBe true
    TypedActs.tryRun(rightOuter.plan).isDefined shouldBe true
    TypedActs.tryRun(fullOuter.plan).isDefined shouldBe true
    leftOuter.collect().toList should contain theSameElementsAs row(leftOuter.collect().toList)
    rightOuter.collect().toList should contain theSameElementsAs row(rightOuter.collect().toList)
    fullOuter.collect().toList should contain theSameElementsAs row(fullOuter.collect().toList)
  }
