package com.ewoodbury.scarlet.execution
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Partition, Plan, TypedJoin}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * The join sum against the row path, hints included.
 *
 * The oracle is a columnar-off `collect`, not a stored checksum. A null measured value that
 * matches adds as zero. A null that does not match stays columnar. Keys `0` and `80` share a home
 * slot in a 16-slot table and the same shuffle partition; their sums stay separate. The move ran
 * the sum on the wide join and group SQL uses, so the sort-merge hint lowers to a wide hash join
 * and the broadcast hint to a wide broadcast join; every case below runs on the column path, which
 * is what each `TypedActs.tryRun` check pins. The budgets the typed probe sum refused no longer
 * decline: the wide operators run the over-budget shapes on columns.
 */
@SuppressWarnings(Array("org.wartremover.warts.Null"))
class TestJoinProbeSum
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with RowPathSupport:

  private val originalConf = EngineConfig.get
  private val partitions = 2

  private val hashArm =
    "WideCompute(WideHashJoin(WideGroupList(Scan),WideGroupList(WideProject(Scan))))"
  private val hashRightArm =
    "WideCompute(WideHashJoin(WideGroupList(WideProject(Scan)),WideGroupList(Scan)))"
  private val broadcastArm =
    "WideCompute(WideBroadcastJoin(WideGroupList(Scan),WideGroupList(WideProject(Scan))))"
  private val broadcastRightArm =
    "WideCompute(WideBroadcastJoin(WideGroupList(WideProject(Scan)),WideGroupList(Scan)))"

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8192,
        threadPoolSize = 2,
        defaultPartitions = 4,
        spillEnabled = true,
      ),
    )
    ScarletRuntime.get.shuffle.clear()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    EngineConfig.set(originalConf)
    super.afterEach()

  "a join sum" should "match the row path for both columns" in {
    val left = pairs(Array(1, 1, 2), Array(10, 20, 3))
    val right = pairs(Array(1, 2, 2), Array(4, 5, 6))
    val joined = left.join(right)
    joined.sumJoinLeft.collect().toMap shouldBe Map(1 -> 30L, 2 -> 6L)
    joined.sumJoinLeft.collect().toMap shouldBe rowMap(joined.sumJoinLeft)
    joined.sumJoinRight.collect().toMap shouldBe Map(1 -> 8L, 2 -> 11L)
    joined.sumJoinRight.collect().toMap shouldBe rowMap(joined.sumJoinRight)
    TypedActs.tryRun(joined.sumJoinLeft.plan).isDefined shouldBe true
    PhysicalPlanner.lower(joined.sumJoinLeft.plan).map(_.shape) shouldBe Some(hashArm)
  }

  it should "keep two keys that share a hash slot" in {
    // tableSize(4) is 16. Both keys mix into slot 0 and both land in shuffle partition 0.
    val leftKey = 0
    val rightKey = 80
    (ColumnHash.mix(leftKey) & 15) shouldBe (ColumnHash.mix(rightKey) & 15)
    Math.floorMod(leftKey, 4) shouldBe Math.floorMod(rightKey, 4)
    ColumnHash.tableSize(4) shouldBe 16
    val left = pairs(Array(leftKey, leftKey, rightKey, rightKey), Array(5, 7, 50, 1))
    val right = pairs(Array(leftKey, rightKey, rightKey, rightKey), Array(4, 3, 3, 9))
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
    val sortedArm = PhysicalPlanner.lower(sorted.plan).map(_.shape).getOrElse("")
    sortedArm shouldBe hashArm
    sortedArm.contains("SortMergeJoin") shouldBe false

    val broadcast = left.broadcastJoin(right).sumJoinLeft
    broadcast.collect().toMap shouldBe leftSums
    broadcast.collect().toMap shouldBe rowMap(broadcast)
    val broadcastLowered = PhysicalPlanner.lower(broadcast.plan).map(_.shape).getOrElse("")
    broadcastLowered shouldBe broadcastArm
    broadcastLowered.contains("Exchange") shouldBe false
  }

  it should "add zero for a null measured value only when that row matches" in {
    // A present pair is first so the scan witnesses int pairs. The null value is a later hole.
    val missed = nullPairs(Seq(cell(2, 5), cell(1, null)), Seq(cell(2, 1)))
    missed.sumJoinLeft.collect().toMap shouldBe Map(2 -> 5L)
    missed.sumJoinLeft.collect().toMap shouldBe rowMap(missed.sumJoinLeft)
    TypedActs.tryRun(missed.sumJoinLeft.plan).isDefined shouldBe true

    val matched = nullPairs(Seq(cell(2, 5), cell(1, null)), Seq(cell(1, 1), cell(2, 1)))
    matched.sumJoinLeft.collect().toMap shouldBe Map(1 -> 0L, 2 -> 5L)
    matched.sumJoinLeft.collect().toMap shouldBe rowMap(matched.sumJoinLeft)
    TypedActs.tryRun(matched.sumJoinLeft.plan).isDefined shouldBe true

    val broadcastMatched = nullPairs(
      Seq(cell(2, 5), cell(1, null)),
      Seq(cell(1, 1), cell(2, 1)),
      Some(Plan.JoinStrategy.Broadcast),
    ).sumJoinLeft
    broadcastMatched.collect().toMap shouldBe Map(1 -> 0L, 2 -> 5L)
    broadcastMatched.collect().toMap shouldBe rowMap(broadcastMatched)
    TypedActs.tryRun(broadcastMatched.plan).isDefined shouldBe true
  }

  it should "sum a match when the unmeasured side is null" in {
    val joined = nullPairs(Seq(cell(1, 10), cell(2, 4)), Seq(cell(2, 3), cell(1, null)))
    joined.sumJoinLeft.collect().toMap shouldBe Map(1 -> 10L, 2 -> 4L)
    joined.sumJoinLeft.collect().toMap shouldBe rowMap(joined.sumJoinLeft)
    TypedActs.tryRun(joined.sumJoinLeft.plan).isDefined shouldBe true
    joined.sumJoinRight.collect().toMap shouldBe Map(1 -> 0L, 2 -> 3L)
    joined.sumJoinRight.collect().toMap shouldBe rowMap(joined.sumJoinRight)
    TypedActs.tryRun(joined.sumJoinRight.plan).isDefined shouldBe true
  }

  it should "run the wide operators when a build bucket exceeds the spill budget" in {
    // The typed probe sum declined an over-budget build bucket and ran the row path. The wide
    // operators do not decline on the budget: the column path runs and the sums still match.
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(spillEnabled = true, spillBudgetBytes = 1L))
      ScarletRuntime.get.shuffle.clear()
      val joined = pairs(Array(1, 2), Array(10, 20)).join(pairs(Array(1, 2), Array(3, 4)))
      val summed = joined.sumJoinLeft
      PhysicalPlanner.lower(summed.plan).isDefined shouldBe true
      TypedActs.tryRun(summed.plan).isDefined shouldBe true
      summed.collect().toMap shouldBe rowMap(summed)
      summed.collect().toMap shouldBe Map(1 -> 10L, 2 -> 20L)
      val sorted = pairs(Array(1, 2), Array(10, 20))
        .sortMergeJoin(pairs(Array(1, 2), Array(3, 4)))
        .sumJoinLeft
      PhysicalPlanner.lower(sorted.plan).isDefined shouldBe true
      TypedActs.tryRun(sorted.plan).isDefined shouldBe true
      sorted.collect().toMap shouldBe rowMap(sorted)
    finally
      EngineConfig.set(saved)
      ScarletRuntime.get.shuffle.clear()
  }

  it should "publish an empty sum for an empty side" in {
    val present = pairs(Array(1, 2), Array(10, 20))
    val empty = pairs(Array.empty[Int], Array.empty[Int])
    val noLeft = empty.join(present).sumJoinLeft
    val noRight = present.join(empty).sumJoinLeft
    val neither = empty.join(empty).sumJoinRight
    noLeft.collect().toMap shouldBe Map.empty[Int, Long]
    noLeft.collect().toMap shouldBe rowMap(noLeft)
    noRight.collect().toMap shouldBe rowMap(noRight)
    neither.collect().toMap shouldBe rowMap(neither)
    TypedActs.tryRun(noLeft.plan).isDefined shouldBe true
    TypedActs.tryRun(noRight.plan).isDefined shouldBe true
    TypedActs.tryRun(neither.plan).isDefined shouldBe true
    val sortedEmpty = empty.sortMergeJoin(present).sumJoinLeft
    sortedEmpty.collect().toMap shouldBe rowMap(sortedEmpty)
    TypedActs.tryRun(sortedEmpty.plan).isDefined shouldBe true
    val broadcastEmpty = empty.broadcastJoin(present).sumJoinLeft
    broadcastEmpty.collect().toMap shouldBe rowMap(broadcastEmpty)
    TypedActs.tryRun(broadcastEmpty.plan).isDefined shouldBe true
  }

  it should "sum a high-cardinality key set" in {
    val width = 2048
    val keys = Array.tabulate(width)(i => i + 1)
    val values = Array.tabulate(width)(i => i % 17)
    val probeKeys = Array.tabulate(width * 2)(i => (i % width) + 1)
    val probeValues = Array.fill(width * 2)(1)
    val summed = pairs(keys, values).join(pairs(probeKeys, probeValues)).sumJoinLeft
    summed.collect().toMap shouldBe rowMap(summed)
    TypedActs.tryRun(summed.plan).isDefined shouldBe true
    val broadcast = pairs(keys, values)
      .broadcastJoin(pairs(probeKeys, probeValues))
      .sumJoinLeft
    broadcast.collect().toMap shouldBe rowMap(broadcast)
    TypedActs.tryRun(broadcast.plan).isDefined shouldBe true
  }

  it should "drop a null key, hash an explicit sort-merge sum, and probe a broadcast sum" in {
    val joined = nullPairs(Seq(cell(1, 4), cell(null, 9)), Seq(cell(1, 2), cell(null, 8)))
    joined.sumJoinLeft.collect().toMap shouldBe Map(1 -> 4L)
    joined.sumJoinLeft.collect().toMap shouldBe rowMap(joined.sumJoinLeft)
    TypedActs.tryRun(joined.sumJoinLeft.plan).isDefined shouldBe true

    val left = pairs(Array(1, 2), Array(10, 20))
    val right = pairs(Array(1), Array(3))
    val sorted = left.sortMergeJoin(right).sumJoinLeft
    val sortedRight = left.sortMergeJoin(right).sumJoinRight
    val broadcast = left.broadcastJoin(right).sumJoinLeft
    val broadcastRight = left.broadcastJoin(right).sumJoinRight
    val arm = PhysicalPlanner.lower(sorted.plan).map(_.shape).getOrElse("")
    arm shouldBe hashArm
    arm.contains("SortMergeJoin") shouldBe false
    TypedActs.tryRun(sorted.plan).isDefined shouldBe true
    sorted.collect().toMap shouldBe Map(1 -> 10L)
    sorted.collect().toMap shouldBe rowMap(sorted)
    val rightArm = PhysicalPlanner.lower(sortedRight.plan).map(_.shape).getOrElse("")
    rightArm shouldBe hashRightArm
    rightArm.contains("SortMergeJoin") shouldBe false
    sortedRight.collect().toMap shouldBe Map(1 -> 3L)
    sortedRight.collect().toMap shouldBe rowMap(sortedRight)
    TypedActs.tryRun(sortedRight.plan).isDefined shouldBe true
    val broadcastLowered = PhysicalPlanner.lower(broadcast.plan).map(_.shape).getOrElse("")
    broadcastLowered shouldBe broadcastArm
    broadcastLowered.contains("Exchange") shouldBe false
    TypedActs.tryRun(broadcast.plan).isDefined shouldBe true
    broadcast.collect().toMap shouldBe Map(1 -> 10L)
    broadcast.collect().toMap shouldBe rowMap(broadcast)
    val broadcastRightShape =
      PhysicalPlanner.lower(broadcastRight.plan).map(_.shape).getOrElse("")
    broadcastRightShape shouldBe broadcastRightArm
    broadcastRightShape.contains("Exchange") shouldBe false
    TypedActs.tryRun(broadcastRight.plan).isDefined shouldBe true
    broadcastRight.collect().toMap shouldBe Map(1 -> 3L)
    broadcastRight.collect().toMap shouldBe rowMap(broadcastRight)

    val broadcastNull = nullPairs(
      Seq(cell(1, 4), cell(null, 9)),
      Seq(cell(1, 2), cell(null, 8)),
      Some(Plan.JoinStrategy.Broadcast),
    ).sumJoinLeft
    broadcastNull.collect().toMap shouldBe Map(1 -> 4L)
    broadcastNull.collect().toMap shouldBe rowMap(broadcastNull)
    TypedActs.tryRun(broadcastNull.plan).isDefined shouldBe true

    val sortedNull = nullPairs(
      Seq(cell(1, 4), cell(null, 9)),
      Seq(cell(1, 2), cell(null, 8)),
      Some(Plan.JoinStrategy.SortMerge),
    ).sumJoinLeft
    sortedNull.collect().toMap shouldBe Map(1 -> 4L)
    sortedNull.collect().toMap shouldBe rowMap(sortedNull)
    TypedActs.tryRun(sortedNull.plan).isDefined shouldBe true

    val sortedNullValue = nullPairs(
      Seq(cell(2, 5), cell(1, null)),
      Seq(cell(1, 1), cell(2, 1)),
      Some(Plan.JoinStrategy.SortMerge),
    ).sumJoinLeft
    sortedNullValue.collect().toMap shouldBe Map(1 -> 0L, 2 -> 5L)
    sortedNullValue.collect().toMap shouldBe rowMap(sortedNullValue)
    TypedActs.tryRun(sortedNullValue.plan).isDefined shouldBe true

    val filtered = pairs(Array(1, 2, 3, 4), Array(10, -1, 7, 8))
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
      .sortMergeJoin(
        pairs(Array(1, 2, 4, 5), Array(3, 60, 1, 9))
          .filterKeys((key: Int) => key % 3 != 0)
          .filterValues((value: Int) => value < 50),
      )
      .sumJoinLeft
    PhysicalPlanner.lower(filtered.plan).map(_.shape) shouldBe Some(hashArm)
    filtered.collect().toMap shouldBe rowMap(filtered)
    filtered.collect().toMap shouldBe Map(1 -> 10L, 4 -> 8L)

    val broadcastFiltered = pairs(Array(1, 2, 3, 4), Array(10, -1, 7, 8))
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
      .broadcastJoin(
        pairs(Array(1, 2, 4, 5), Array(3, 60, 1, 9))
          .filterKeys((key: Int) => key % 3 != 0)
          .filterValues((value: Int) => value < 50),
      )
      .sumJoinLeft
    PhysicalPlanner.lower(broadcastFiltered.plan).map(_.shape) shouldBe Some(broadcastArm)
    broadcastFiltered.collect().toMap shouldBe rowMap(broadcastFiltered)
    broadcastFiltered.collect().toMap shouldBe Map(1 -> 10L, 4 -> 8L)
  }

  it should "run the wide operators when a broadcast build exceeds the broadcast budget" in {
    // The wide broadcast join does not consult broadcastBuildBudgetBytes: the over-budget build
    // the typed probe sum refused runs on columns and matches the row path.
    val saved = EngineConfig.get
    try
      val left = pairs(Array(1, 2), Array(10, 20))
      val right = pairs(Array(1), Array(3))
      val summed = left.broadcastJoin(right).sumJoinLeft
      val estimate = HashJoin.retainedBuildBytes(2)
      EngineConfig.set(saved.copy(broadcastBuildBudgetBytes = estimate - 1L))
      ScarletRuntime.get.shuffle.clear()
      PhysicalPlanner.lower(summed.plan).map(_.shape) shouldBe Some(broadcastArm)
      TypedActs.tryRun(summed.plan).isDefined shouldBe true
      summed.collect().toMap shouldBe rowMap(summed)
      summed.collect().toMap shouldBe Map(1 -> 10L)
      val emptyLeft = pairs(Array.empty[Int], Array.empty[Int]).broadcastJoin(right).sumJoinLeft
      TypedActs.tryRun(emptyLeft.plan).isDefined shouldBe true
      emptyLeft.collect().toMap shouldBe rowMap(emptyLeft)
    finally
      EngineConfig.set(saved)
      ScarletRuntime.get.shuffle.clear()
  }

  it should "sum a remapped key from the probe" in {
    val mapped = pairs(Array(11, 21), Array(4, 5)).mapIntKey(key => key % 10)
    val right = pairs(Array(1, 1), Array(3, 4))
    val remapped = mapped.join(right).sumJoinLeft
    PhysicalPlanner.lower(remapped.plan).map(_.shape) shouldBe Some(hashArm)
    TypedActs.tryRun(remapped.plan).isDefined shouldBe true
    remapped.collect().toMap shouldBe Map(1 -> 18L)
    remapped.collect().toMap shouldBe rowMap(remapped)

    val broadcastMapped = mapped.broadcastJoin(right).sumJoinLeft
    PhysicalPlanner.lower(broadcastMapped.plan).map(_.shape) shouldBe Some(broadcastArm)
    TypedActs.tryRun(broadcastMapped.plan).isDefined shouldBe true
    broadcastMapped.collect().toMap shouldBe Map(1 -> 18L)
    broadcastMapped.collect().toMap shouldBe rowMap(broadcastMapped)

    val remappedRight = mapped.join(right).sumJoinRight
    PhysicalPlanner.lower(remappedRight.plan).map(_.shape) shouldBe Some(hashRightArm)
    TypedActs.tryRun(remappedRight.plan).isDefined shouldBe true
    remappedRight.collect().toMap shouldBe Map(1 -> 14L)
    remappedRight.collect().toMap shouldBe rowMap(remappedRight)

    val probeMapped = pairs(Array(1, 2), Array(10, 20))
      .join(pairs(Array(11, 22), Array(3, 4)).mapIntKey(key => key % 10))
      .sumJoinLeft
    PhysicalPlanner.lower(probeMapped.plan).map(_.shape) shouldBe Some(hashArm)
    probeMapped.collect().toMap shouldBe Map(1 -> 10L, 2 -> 20L)
    probeMapped.collect().toMap shouldBe rowMap(probeMapped)

    // The slot sees the mapped key. Filtering the source would drop both rows.
    val shifted = pairs(Array(1, 3), Array(10, 20)).mapIntKey(key => key + 10)
    val filteredJoin = shifted
      .filterKeys((key: Int) => key > 12)
      .join(pairs(Array(11, 13), Array(1, 2)))
      .sumJoinLeft
    PhysicalPlanner.lower(filteredJoin.plan).map(_.shape) shouldBe Some(hashArm)
    filteredJoin.collect().toMap shouldBe Map(13 -> 20L)
    filteredJoin.collect().toMap shouldBe rowMap(filteredJoin)

    // Filters stay under the map. Skipping the map would leave keys 11 and 13, which miss.
    val filtered = pairs(Array(11, 12, 13), Array(10, -1, 7))
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
      .mapIntKey(key => key % 10)
      .join(pairs(Array(1, 2), Array(3, 4)))
      .sumJoinLeft
    PhysicalPlanner.lower(filtered.plan).map(_.shape) shouldBe Some(hashArm)
    filtered.collect().toMap shouldBe Map(1 -> 10L)
    filtered.collect().toMap shouldBe rowMap(filtered)

    val twice = pairs(Array(11, 21), Array(4, 5)).mapIntKey(_ + 1).mapIntKey(_ % 10)
    val nested = twice.join(pairs(Array(2, 2), Array(3, 4))).sumJoinLeft
    PhysicalPlanner.lower(nested.plan).map(_.shape) shouldBe Some(hashArm)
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
    PhysicalPlanner.lower(summed.plan).map(_.shape) shouldBe Some(hashArm)
    TypedActs.tryRun(summed.plan).isDefined shouldBe true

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
    val broadcastShape = PhysicalPlanner.lower(broadcast.plan).map(_.shape).getOrElse("")
    broadcastShape shouldBe broadcastArm
    broadcastShape.contains("Exchange") shouldBe false
    TypedActs.tryRun(broadcast.plan).isDefined shouldBe true
  }

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Null"))
  private def cell(key: Any, value: Any): (Any, Any) = (key, value)

  private def pairs(keys: Array[Int], values: Array[Int]): Dataset[(Int, Int)] =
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

  private def rowMap(data: Dataset[(Int, Long)]): Map[Int, Long] =
    row(data.collect().toMap)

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
      strategy: Option[Plan.JoinStrategy] = None,
  ): Dataset[(Int, (Int, Int))] =
    def source(rows: Seq[(Any, Any)]): Dataset[(Int, Int)] =
      DatasetPlans(Plan.Source(Seq(Partition(rows))).asInstanceOf[Plan[(Int, Int)]])
    DatasetPlans(
      TypedJoin.inner(source(left).plan, source(right).plan, TypedJoin.hint(strategy)),
    )
