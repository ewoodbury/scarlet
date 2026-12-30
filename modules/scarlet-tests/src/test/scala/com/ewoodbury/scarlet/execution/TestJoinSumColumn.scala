package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Measure, Partition, Plan, TypedJoin}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * The typed join-then-sum on the column path.
 *
 * The route test proves `sumJoinLeft`/`sumJoinRight` lower onto the wide join and group operators
 * SQL uses, and that each per-side aggregate shape is one the int-key group kernel runs. The
 * result tests pin the scaladoc rules against the row-path oracle: a null key is dropped, a null
 * measured value that matches adds as zero, side filters stay, an empty side publishes nothing,
 * and a hand-built `Pairs` source keeps its nulls. The row-parity, budget, and key-map cases the
 * retired probe-sum tests pinned live here too, repinned onto the wide operators.
 */
@SuppressWarnings(Array("org.wartremover.warts.Null"))
class TestJoinSumColumn
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with RowPathSupport:

  private val originalConf = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8192,
        threadPoolSize = 2,
        defaultPartitions = 4,
      ),
    )
    ScarletRuntime.get.shuffle.clear()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    EngineConfig.set(originalConf)
    super.afterEach()

  "the join sum" should "lower onto the SQL wide join and group operators" in {
    val summed = pairs(2)(Array(1, 1, 2), Array(10, 20, 3))
      .join(pairs(2)(Array(1, 2, 2), Array(4, 5, 6)))
      .sumJoinLeft
    PhysicalPlanner.lower(summed.plan) match
      case Some(root) =>
        root.kind shouldBe PhysicalOp.Kind.Columns
        root shouldBe a[PhysicalOp.WideProject]
        root match
          case PhysicalOp.WideProject(join, _, _) =>
            join match
              case PhysicalOp.WideJoin(left, right, _, _, _, _) =>
                left match
                  case PhysicalOp.WideGroupList(_, keys, measures) =>
                    keys shouldBe Vector(0)
                    measures shouldBe Vector(Measure.Sum(1))
                  case other => fail(s"the left side is not a group: $other")
                right match
                  case PhysicalOp.WideGroupList(_, keys, measures) =>
                    keys shouldBe Vector(0)
                    measures shouldBe Vector.empty[Measure]
                  case other => fail(s"the right side is not a group: $other")
              case other => fail(s"the join is not a wide join: $other")
          case other => fail(s"the root project is not over a join: $other")
      case None => fail("the join sum does not lower")
  }

  it should "lower the right sum onto the right value column" in {
    val summed = pairs(2)(Array(1, 1, 2), Array(10, 20, 3))
      .join(pairs(2)(Array(1, 2, 2), Array(4, 5, 6)))
      .sumJoinRight
    PhysicalPlanner.lower(summed.plan) match
      case Some(root) =>
        root.kind shouldBe PhysicalOp.Kind.Columns
        root shouldBe a[PhysicalOp.WideProject]
        root match
          case PhysicalOp.WideProject(join, _, _) =>
            join match
              case PhysicalOp.WideJoin(left, right, _, _, _, _) =>
                left match
                  case PhysicalOp.WideGroupList(_, keys, measures) =>
                    keys shouldBe Vector(0)
                    measures shouldBe Vector.empty[Measure]
                  case other => fail(s"the left side is not a group: $other")
                right match
                  case PhysicalOp.WideGroupList(_, keys, measures) =>
                    keys shouldBe Vector(0)
                    measures shouldBe Vector(Measure.Sum(1))
                  case other => fail(s"the right side is not a group: $other")
              case other => fail(s"the join is not a wide join: $other")
          case other => fail(s"the root project is not over a join: $other")
      case None => fail("the join sum does not lower")
  }

  it should "run both per-side shapes on the int-key group kernel" in {
    // The one-int-key sum-only and count-only shapes are what JoinedGroup splits into. Both must
    // be shapes [[WideGroup.listed]] runs, so neither side reaches the boxed cell fold.
    val fields = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("v", ColumnKind.Int32),
    )
    val batch = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32),
      Vector(
        Int32Column.of(Array(1, 1, 2), Validity.allValid(3), 3),
        Int32Column.of(Array(10, 20, 30), Validity.allValid(3), 3),
      ),
      3,
    )
    WideGroup
      .listed(Vector(batch), fields, Vector(0), Vector(Measure.Sum(1)))
      .isDefined shouldBe true
    WideGroup
      .listed(Vector(batch), fields, Vector(0), Vector.empty)
      .isDefined shouldBe true
  }

  it should "match the row path for both sum columns at one and four partitions" in {
    val keys = Array(1, 1, 2, 3, 3, 3, 4)
    val values = Array(10, 20, 3, 4, 5, 6, 7)
    val otherKeys = Array(1, 2, 2, 3, 4, 4, 5)
    val otherValues = Array(1, 2, 3, 4, 5, 6, 7)
    for partitions <- Seq(1, 4) do
      val left = pairs(partitions)(keys, values)
      val right = pairs(partitions)(otherKeys, otherValues)
      val summed = left.join(right).sumJoinLeft
      summed.collect().toMap shouldBe rowMap(summed)
      summed.collect().toMap shouldBe Map(1 -> 30L, 2 -> 6L, 3 -> 15L, 4 -> 14L)
      val summedRight = left.join(right).sumJoinRight
      summedRight.collect().toMap shouldBe rowMap(summedRight)
      summedRight.collect().toMap shouldBe Map(1 -> 2L, 2 -> 5L, 3 -> 12L, 4 -> 11L)
  }

  it should "keep the null key and null value rules of the scaladoc" in {
    // A null key never matches and never forms a group.
    val nullKey = nullPairs(Seq(cell(1, 4), cell(null, 9)), Seq(cell(1, 2), cell(null, 8)))
    nullKey.sumJoinLeft.collect().toMap shouldBe Map(1 -> 4L)
    nullKey.sumJoinLeft.collect().toMap shouldBe rowMap(nullKey.sumJoinLeft)

    // A null measured value that matches adds as zero; the key still publishes.
    val nullValue = nullPairs(Seq(cell(2, 5), cell(1, null)), Seq(cell(1, 1), cell(2, 1)))
    nullValue.sumJoinLeft.collect().toMap shouldBe Map(1 -> 0L, 2 -> 5L)
    nullValue.sumJoinLeft.collect().toMap shouldBe rowMap(nullValue.sumJoinLeft)
    nullValue.sumJoinRight.collect().toMap shouldBe Map(1 -> 1L, 2 -> 1L)
    nullValue.sumJoinRight.collect().toMap shouldBe rowMap(nullValue.sumJoinRight)

    // A null that does not match stays out of the sum.
    val missed = nullPairs(Seq(cell(2, 5), cell(1, null)), Seq(cell(2, 1)))
    missed.sumJoinLeft.collect().toMap shouldBe Map(2 -> 5L)
    missed.sumJoinLeft.collect().toMap shouldBe rowMap(missed.sumJoinLeft)
  }

  it should "keep the side filters and publish nothing for an empty side" in {
    val filtered = pairs(2)(Array(1, 2, 3, 4), Array(10, -1, 7, 8))
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
      .join(
        pairs(2)(Array(1, 2, 4, 5), Array(3, 60, 1, 9))
          .filterKeys((key: Int) => key % 3 != 0)
          .filterValues((value: Int) => value < 50),
      )
      .sumJoinLeft
    filtered.collect().toMap shouldBe rowMap(filtered)
    filtered.collect().toMap shouldBe Map(1 -> 10L, 4 -> 8L)

    val present = pairs(2)(Array(1, 2), Array(10, 20))
    val empty = pairs(2)(Array.empty[Int], Array.empty[Int])
    val noLeft = empty.join(present).sumJoinLeft
    val noRight = present.join(empty).sumJoinLeft
    val neither = empty.join(empty).sumJoinRight
    noLeft.collect() shouldBe Seq.empty[(Int, Long)]
    noRight.collect() shouldBe rowMap(noRight).toSeq
    neither.collect() shouldBe rowMap(neither).toSeq
    val sortedEmpty = empty.sortMergeJoin(present).sumJoinLeft
    sortedEmpty.collect() shouldBe rowMap(sortedEmpty).toSeq
    val broadcastEmpty = empty.broadcastJoin(present).sumJoinLeft
    broadcastEmpty.collect() shouldBe rowMap(broadcastEmpty).toSeq
  }

  it should "keep the nulls of a hand-built Pairs source" in {
    // The #921 gap: a source whose descriptor claims int pairs still carries null cells.
    val left = declaredPairs(Seq(cell(1, 4), cell(null, 9), cell(2, 5)))
    val right = declaredPairs(Seq(cell(2, 7), cell(null, 8), cell(3, 1)))
    val summed =
      DatasetPlans(TypedJoin.inner[Int, Int, Int](left.plan, right.plan, None)).sumJoinLeft
    summed.collect().toMap shouldBe rowMap(summed)
    summed.collect().toMap shouldBe Map(2 -> 5L)

    val nullValue = declaredPairs(Seq(cell(1, 4), cell(2, null)))
    val other = declaredPairs(Seq(cell(1, 2), cell(2, 1)))
    val joined =
      DatasetPlans(TypedJoin.inner[Int, Int, Int](nullValue.plan, other.plan, None)).sumJoinLeft
    joined.collect().toMap shouldBe Map(1 -> 4L, 2 -> 0L)
    joined.collect().toMap shouldBe rowMap(joined)
  }

  it should "lower the broadcast and sort-merge hints onto the same wide operators" in {
    val left = pairs(2)(Array(1, 2), Array(10, 20))
    val right = pairs(2)(Array(1), Array(3))
    val broadcast = left.broadcastJoin(right).sumJoinLeft
    val sorted = left.sortMergeJoin(right).sumJoinLeft
    broadcast.collect().toMap shouldBe Map(1 -> 10L)
    broadcast.collect().toMap shouldBe rowMap(broadcast)
    sorted.collect().toMap shouldBe Map(1 -> 10L)
    sorted.collect().toMap shouldBe rowMap(sorted)
    for plan <- Seq(broadcast.plan, sorted.plan) do
      PhysicalPlanner.lower(plan) match
        case Some(root) =>
          root.kind shouldBe PhysicalOp.Kind.Columns
          root shouldBe a[PhysicalOp.WideProject]
        case None => fail("a hinted join sum does not lower")
  }

  it should "keep two keys that share a hash slot" in {
    // tableSize(4) is 16. Both keys mix into slot 0 and both land in shuffle partition 0.
    val leftKey = 0
    val rightKey = 80
    (ColumnHash.mix(leftKey) & 15) shouldBe (ColumnHash.mix(rightKey) & 15)
    Math.floorMod(leftKey, 4) shouldBe Math.floorMod(rightKey, 4)
    ColumnHash.tableSize(4) shouldBe 16
    val left = pairs(2)(Array(leftKey, leftKey, rightKey, rightKey), Array(5, 7, 50, 1))
    val right = pairs(2)(Array(leftKey, rightKey, rightKey, rightKey), Array(4, 3, 3, 9))
    val joined = left.join(right)
    val leftSums = joined.sumJoinLeft.collect().toMap
    leftSums shouldBe rowMap(joined.sumJoinLeft)
    leftSums shouldBe Map(leftKey -> 12L, rightKey -> 153L)
    val rightSums = joined.sumJoinRight.collect().toMap
    rightSums shouldBe rowMap(joined.sumJoinRight)
    rightSums shouldBe Map(leftKey -> 8L, rightKey -> 30L)

    val sorted = left.sortMergeJoin(right).sumJoinLeft
    sorted.collect().toMap shouldBe leftSums
    sorted.collect().toMap shouldBe rowMap(sorted)

    val broadcast = left.broadcastJoin(right).sumJoinLeft
    broadcast.collect().toMap shouldBe leftSums
    broadcast.collect().toMap shouldBe rowMap(broadcast)
  }

  it should "sum a match when the unmeasured side is null" in {
    val joined = nullPairs(Seq(cell(1, 10), cell(2, 4)), Seq(cell(2, 3), cell(1, null)))
    joined.sumJoinLeft.collect().toMap shouldBe Map(1 -> 10L, 2 -> 4L)
    joined.sumJoinLeft.collect().toMap shouldBe rowMap(joined.sumJoinLeft)
    joined.sumJoinRight.collect().toMap shouldBe Map(1 -> 0L, 2 -> 3L)
    joined.sumJoinRight.collect().toMap shouldBe rowMap(joined.sumJoinRight)
  }

  it should "sum a high-cardinality key set" in {
    val width = 2048
    val keys = Array.tabulate(width)(i => i + 1)
    val values = Array.tabulate(width)(i => i % 17)
    val probeKeys = Array.tabulate(width * 2)(i => (i % width) + 1)
    val probeValues = Array.fill(width * 2)(1)
    val summed = pairs(2)(keys, values).join(pairs(2)(probeKeys, probeValues)).sumJoinLeft
    summed.collect().toMap shouldBe rowMap(summed)
    val broadcast =
      pairs(2)(keys, values).broadcastJoin(pairs(2)(probeKeys, probeValues)).sumJoinLeft
    broadcast.collect().toMap shouldBe rowMap(broadcast)
  }

  it should "run the spill budget the typed probe sum refused against the wide operators" in {
    // The typed probe sum declined an over-budget build bucket and ran the row path. The wide
    // operators do not decline on the budget: the sums still match the row path.
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(spillEnabled = true, spillBudgetBytes = 1L))
      ScarletRuntime.get.shuffle.clear()
      val summed = pairs(2)(Array(1, 2), Array(10, 20))
        .join(pairs(2)(Array(1, 2), Array(3, 4)))
        .sumJoinLeft
      PhysicalPlanner.lower(summed.plan).isDefined shouldBe true
      summed.collect().toMap shouldBe rowMap(summed)
      summed.collect().toMap shouldBe Map(1 -> 10L, 2 -> 20L)
      val sorted = pairs(2)(Array(1, 2), Array(10, 20))
        .sortMergeJoin(pairs(2)(Array(1, 2), Array(3, 4)))
        .sumJoinLeft
      sorted.collect().toMap shouldBe rowMap(sorted)
    finally
      EngineConfig.set(saved)
      ScarletRuntime.get.shuffle.clear()
  }

  it should "ignore the broadcast build budget the typed probe sum enforced" in {
    // The wide broadcast join does not consult broadcastBuildBudgetBytes, so the over-budget
    // build the typed probe sum refused now runs on columns and matches the row path.
    val saved = EngineConfig.get
    try
      val left = pairs(2)(Array(1, 2), Array(10, 20))
      val right = pairs(2)(Array(1), Array(3))
      val summed = left.broadcastJoin(right).sumJoinLeft
      val estimate = HashJoin.retainedBuildBytes(2)
      EngineConfig.set(saved.copy(broadcastBuildBudgetBytes = estimate - 1L))
      ScarletRuntime.get.shuffle.clear()
      PhysicalPlanner.lower(summed.plan).map(_.shape) shouldBe Some(
        "WideCompute(WideBroadcastJoin(WideGroupList(Scan),WideGroupList(WideProject(Scan))))",
      )
      summed.collect().toMap shouldBe rowMap(summed)
      summed.collect().toMap shouldBe Map(1 -> 10L)
    finally
      EngineConfig.set(saved)
      ScarletRuntime.get.shuffle.clear()
  }

  it should "sum a remapped key from the probe" in {
    val mapped = pairs(2)(Array(11, 21), Array(4, 5)).mapIntKey(key => key % 10)
    val right = pairs(2)(Array(1, 1), Array(3, 4))
    val remapped = mapped.join(right).sumJoinLeft
    remapped.collect().toMap shouldBe Map(1 -> 18L)
    remapped.collect().toMap shouldBe rowMap(remapped)

    val broadcastMapped = mapped.broadcastJoin(right).sumJoinLeft
    broadcastMapped.collect().toMap shouldBe Map(1 -> 18L)
    broadcastMapped.collect().toMap shouldBe rowMap(broadcastMapped)

    val remappedRight = mapped.join(right).sumJoinRight
    remappedRight.collect().toMap shouldBe Map(1 -> 14L)
    remappedRight.collect().toMap shouldBe rowMap(remappedRight)

    val probeMapped = pairs(2)(Array(1, 2), Array(10, 20))
      .join(pairs(2)(Array(11, 22), Array(3, 4)).mapIntKey(key => key % 10))
      .sumJoinLeft
    probeMapped.collect().toMap shouldBe Map(1 -> 10L, 2 -> 20L)
    probeMapped.collect().toMap shouldBe rowMap(probeMapped)

    // The slot sees the mapped key. Filtering the source would drop both rows.
    val shifted = pairs(2)(Array(1, 3), Array(10, 20)).mapIntKey(key => key + 10)
    val filteredJoin = shifted
      .filterKeys((key: Int) => key > 12)
      .join(pairs(2)(Array(11, 13), Array(1, 2)))
      .sumJoinLeft
    filteredJoin.collect().toMap shouldBe Map(13 -> 20L)
    filteredJoin.collect().toMap shouldBe rowMap(filteredJoin)

    // Filters stay under the map. Skipping the map would leave keys 11 and 13, which miss.
    val filtered = pairs(2)(Array(11, 12, 13), Array(10, -1, 7))
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
      .mapIntKey(key => key % 10)
      .join(pairs(2)(Array(1, 2), Array(3, 4)))
      .sumJoinLeft
    filtered.collect().toMap shouldBe Map(1 -> 10L)
    filtered.collect().toMap shouldBe rowMap(filtered)

    val twice = pairs(2)(Array(11, 21), Array(4, 5)).mapIntKey(_ + 1).mapIntKey(_ % 10)
    val nested = twice.join(pairs(2)(Array(2, 2), Array(3, 4))).sumJoinLeft
    nested.collect().toMap shouldBe Map(2 -> 18L)
    nested.collect().toMap shouldBe rowMap(nested)
  }

  it should "drop a null key from mapIntKey and not call the function on it" in {
    val calls = new AtomicInteger
    val summed = boxedPairs(Seq(cell(1, 4), cell(null, 9), cell(2, 5)))
      .mapIntKey { key =>
        calls.incrementAndGet()
        key + 1
      }
      .join(boxedPairs(Seq(cell(2, 7), cell(null, 8), cell(3, 1))))
      .sumJoinLeft
    calls.set(0)
    val columnar = summed.collect().toMap
    calls.get() shouldBe 2
    calls.set(0)
    val rows = rowMap(summed)
    calls.get() shouldBe 2
    columnar shouldBe rows
    columnar shouldBe Map(2 -> 4L, 3 -> 5L)

    val broadcast = boxedPairs(Seq(cell(1, 4), cell(null, 9), cell(2, 5)))
      .mapIntKey { key =>
        calls.incrementAndGet()
        key + 1
      }
      .broadcastJoin(boxedPairs(Seq(cell(2, 7), cell(null, 8), cell(3, 1))))
      .sumJoinLeft
    calls.set(0)
    val broadcastSums = broadcast.collect().toMap
    calls.get() shouldBe 2
    calls.set(0)
    broadcastSums shouldBe rowMap(broadcast)
    calls.get() shouldBe 2
    broadcastSums shouldBe Map(2 -> 4L, 3 -> 5L)
  }

  private def rowMap(data: Dataset[(Int, Long)]): Map[Int, Long] =
    row(data.collect().toMap)

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Null"))
  private def cell(key: Any, value: Any): (Any, Any) = (key, value)

  private def pairs(partitions: Int)(
      keys: Array[Int],
      values: Array[Int],
  ): Dataset[(Int, Int)] =
    DatasetPlans.ofIntPairs(keys, values, partitions)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def boxedPairs(rows: Seq[(Any, Any)]): Dataset[(Int, Int)] =
    DatasetPlans(Plan.Source(Seq(Partition(rows))).asInstanceOf[Plan[(Int, Int)]])

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def declaredPairs(rows: Seq[(Any, Any)]): Dataset[(Int, Int)] =
    DatasetPlans(
      Plan
        .Source(Seq(Partition(rows)), Plan.SourceDescriptor.Pairs)
        .asInstanceOf[Plan[(Int, Int)]],
    )

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def nullPairs(
      left: Seq[(Any, Any)],
      right: Seq[(Any, Any)],
  ): Dataset[(Int, (Int, Int))] =
    def source(rows: Seq[(Any, Any)]): Dataset[(Int, Int)] =
      DatasetPlans(
        Plan.Source(Seq(Partition(rows))).asInstanceOf[Plan[(Int, Int)]],
      )
    DatasetPlans(
      TypedJoin.inner[Int, Int, Int](source(left).plan, source(right).plan, None),
    )
