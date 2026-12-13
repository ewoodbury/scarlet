package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.{Plan, ScarletConf}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * The long and string inner sort-merge suites share their conf lifecycle, row-path oracle, and six
 * case shapes. Each case is registered once here for the suite's key type, in
 * [[OuterColumnarSuite]] setup. The per-kind differences are abstract members: the shape prefix
 * and triples kind, the spill counters, the case data and builders, the decode helpers, and the
 * digest. [[JoinDigest.fromLong]] compares the long multiset, [[JoinDigest.fromString]] the string
 * one; a direct kernel check pins match order. The over-budget case throws and writes no spill
 * file.
 */
abstract class KeyedSortMergeJoinSuite[K, V](joinName: String)
    extends OuterColumnarSuite(joinName)
    with SortMergeRow:

  /** One published join row: the key and the left and right values. */
  protected type Row = (K, (V, V))

  /** The suite's subject, e.g. "long inner sort-merge". */
  protected def suiteLabel: String = s"$joinName inner sort-merge"

  /** The node-name prefix of a lowered shape, e.g. "Long". */
  protected def shapePrefix: String

  /** The sort-merge join shape every agreement case expects. */
  protected def shape: String = s"${shapePrefix}SortMergeJoin(Exchange(Scan), Exchange(Scan))"

  /** The triples kind a lowered sort-merge join produces. */
  protected def triplesKind: PhysicalOp.Kind

  override protected def runningConf: ScarletConf =
    originalConf.copy(columnarExecution = true, defaultShufflePartitions = 4)

  override def beforeEach(): Unit =
    super.beforeEach()
    ScarletRuntime.get.shuffle.clear()
    resetHashSpill()
    SortMergeRuns.resetForTest()

  override def afterEach(): Unit =
    resetHashSpill()
    super.afterEach()

  // --- per-kind members -------------------------------------------------------------

  /** The suite's hash-join spill counters. */
  protected def resetHashSpill(): Unit
  protected def hashSpillFiles(): Long
  protected def hashSpillDir(): String

  /** The empty-side case: one empty side, one present side, at a width. */
  protected def emptyPairs(width: Int): DistCollection[(K, V)]
  protected def presentPairs(width: Int): DistCollection[(K, V)]

  /** The three expected shapes of the empty-side case, one per join combination. */
  protected def emptyCaseShapes: Seq[String]

  /** The direct kernel check: the suite's batches, kernel call, and match-order assertion. */
  protected def assertDuplicateOrder(): Unit

  /** The null-key case's inputs and expected rows. */
  protected def nullKeyLeft(width: Int): DistCollection[(K, V)]
  protected def nullKeyRight(width: Int): DistCollection[(K, V)]
  protected def nullKeyExpected: Iterable[Product]

  /** The ten-times-key case's inputs and expected rows. */
  protected def tenTimesLeft(width: Int): DistCollection[(K, V)]
  protected def tenTimesRight(width: Int): DistCollection[(K, V)]
  protected def tenTimesExpected: Iterable[Product]

  /** The lowering and over-budget cases' join inputs. */
  protected def lowerLeft: DistCollection[(K, V)]
  protected def lowerRight: DistCollection[(K, V)]

  /** How one published columnar result is compared with the expected rows. */
  protected def agreeValues(columnar: List[Row], expected: Iterable[Product]): Unit

  /** The suite's multiset digest agreement, with the difference as the clue. */
  protected def assertDigestsAgree(columnar: List[Row], rowRows: List[Row]): Unit

  /** The suite's triples columns of one lowered plan. */
  protected def tripleBatches(plan: Plan[_]): Vector[ColumnBatch]

  // --- shared helpers ----------------------------------------------------------------

  protected def agree(
      joined: DistCollection[Row],
      expected: Iterable[Product],
      width: Int,
      expectedShape: String,
  ): Unit =
    ScarletConf.set(ScarletConf.get.copy(defaultShufflePartitions = width))
    val columnar = joined.collect().toList
    val rowRows = row(joined.collect().toList)
    agreeValues(columnar, expected)
    assertDigestsAgree(columnar, rowRows)
    ColumnarPlanner.lower(joined.plan).map(_.shape) shouldBe Some(expectedShape)
    tripleBatches(joined.plan).length shouldBe width

  // --- shared cases --------------------------------------------------------------------

  suiteLabel should "match the row path when either side is empty" in {
    Seq(1, 4).foreach { width =>
      val empty = emptyPairs(width)
      val present = presentPairs(width)
      val noRows = Seq.empty[Row]
      val joins = Seq(
        empty.sortMergeJoin(present),
        present.sortMergeJoin(empty),
        empty.sortMergeJoin(empty),
      )
      joins.zip(emptyCaseShapes).foreach { (joined, expectedShape) =>
        agree(joined, noRows, width, expectedShape)
      }
    }
  }

  it should "emit duplicate keys in match order and keep a null value" in {
    assertDuplicateOrder()
  }

  it should "drop a null key and agree with the row path" in {
    Seq(1, 4).foreach { width =>
      agree(nullKeyLeft(width).sortMergeJoin(nullKeyRight(width)), nullKeyExpected, width, shape)
    }
  }

  it should "match a key present ten times on one side" in {
    Seq(1, 4).foreach { width =>
      agree(
        tenTimesLeft(width).sortMergeJoin(tenTimesRight(width)),
        tenTimesExpected,
        width,
        shape,
      )
    }
  }

  it should s"lower to ${shapePrefix}SortMergeJoin and leave hash and broadcast on their nodes" in {
    val left = lowerLeft
    val right = lowerRight
    val broadcastShape = s"${shapePrefix}BroadcastJoin(Scan, Scan)"
    val hashShape = s"${shapePrefix}HashJoin(Exchange(Scan), Exchange(Scan))"
    ColumnarPlanner.lower(left.sortMergeJoin(right).plan).map(_.shape) shouldBe Some(shape)
    ColumnarPlanner.lower(left.sortMergeJoin(right).plan).map(_.kind) shouldBe Some(triplesKind)
    ColumnarPlanner.lower(left.join(right).plan).map(_.shape) shouldBe Some(broadcastShape)
    ColumnarPlanner.lower(left.shuffleHashJoin(right).plan).map(_.shape) shouldBe Some(hashShape)
    ColumnarPlanner.lower(left.broadcastJoin(right).plan).map(_.shape) shouldBe
      Some(broadcastShape)
    ColumnarPlanner.tryTake(left.sortMergeJoin(right).plan, 1).shouldBeEmpty
  }

  it should "throw on an over-budget sort-merge and write no spill file" in {
    ScarletConf.set(
      ScarletConf.get.copy(spillEnabled = true, spillBudgetBytes = 1L, columnarBatchSize = 4),
    )
    val plan = lowerLeft.sortMergeJoin(lowerRight).plan
    val thrown = intercept[IllegalStateException] {
      val _ = ColumnarPlanner.tryRun(plan)
    }
    thrown should not be a[ColumnarFallback]
    thrown.getMessage should include(s"$suiteLabel spill retains about")
    thrown.getMessage should include("above the budget of 1 bytes")
    SortMergeRuns.filesWrittenForTest shouldBe 0L
    SortMergeRuns.lastDirectoryForTest shouldBe ""
    hashSpillFiles() shouldBe 0L
    hashSpillDir() shouldBe ""
    val collected = intercept[IllegalStateException] {
      val _ = lowerLeft.sortMergeJoin(lowerRight).collect()
    }
    collected should not be a[ColumnarFallback]
    SortMergeRuns.filesWrittenForTest shouldBe 0L
    hashSpillFiles() shouldBe 0L
  }
