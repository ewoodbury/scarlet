package com.ewoodbury.scarlet.execution

import java.nio.file.Path

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.{Partition, Plan, ScarletConf, TypedJoin}
import com.ewoodbury.scarlet.execution.schema.KernelChoice

import SortMergeOuterFixture.*

/**
 * Left outer join against the row-path `leftOuterJoin`. The row executor ignores the strategy hint
 * and always shuffle-hashes, so turning columnar execution off is the oracle.
 */
class TestLeftOuterColumnar extends OneSidedOuterSuite(OuterSide.Left):
  import OneSidedOuterSuite.*

  behavior of "broadcast left outer join"

  it should "not match a null build key to probe key 0" in {
    val cases = Seq(
      "null build key beside key 0" -> (
        Seq(Seq(1 -> 10, 0 -> 5)),
        Seq(Seq(0 -> 50, pair(None, Some(99)))),
        Seq((Some(1), Some(10), None), (Some(0), Some(5), Some(50))),
      ),
      "null build key and no real key 0" -> (
        Seq(Seq(0 -> 5)),
        Seq(Seq(pair(Some(1), Some(100)), pair(None, Some(99)))),
        Seq((Some(0), Some(5), None)),
      ),
    )
    cases.foreach { case (label, (leftParts, rightParts, expected)) =>
      withClue(s"$label: ") {
        ScarletConf.set(originalConf.copy(columnarExecution = true))
        val plan = outerPlan(leftParts, rightParts)
        val columnar = canonical(collect(plan, columnar = true))
        columnar should contain theSameElementsAs expected
        columnar.exists(_._3.contains(99)) shouldBe false
        columnar should contain theSameElementsAs canonical(collect(plan, columnar = false))
      }
    }
  }

  it should "record an absence bit on the right value" in {
    val probe = com.ewoodbury.scarlet.columnar.NullableCodec.nullableIntPairs(
      Seq(
        (Some(1), Some(10)),
        (Some(2), Some(11)),
        (Some(3), Some(30)),
        (Some(4), Some(13)),
      ),
    )
    val build = com.ewoodbury.scarlet.columnar.NullableCodec
      .nullableIntPairs(Seq((Some(1), Some(100)), (Some(4), Some(7))))
    val parts = ColumnPipeline.broadcastLeftOuterJoin(
      Vector(probe),
      Vector(build),
      parallelism = 1,
      ScarletConf.get.broadcastBuildBudgetBytes,
    )
    parts.length shouldBe 1
    val batch = parts.headOption.getOrElse(fail("missing probe batch"))
    val keys = BatchColumns.int32(batch, 0)
    val left = BatchColumns.int32(batch, 1)
    val right = BatchColumns.int32(batch, 2)

    val rows = (0 until batch.length).map { row =>
      keys.isAbsent(row) shouldBe false
      val key = if (keys.isValid(row)) Some(keys.values(row)) else None
      (key, left.isValid(row), right.isValid(row), left.isAbsent(row), right.isAbsent(row))
    }
    rows.find(_._1.contains(1)).getOrElse(fail("missing matched row")) shouldBe
      ((Some(1), true, true, false, false))
    rows.find(_._1.contains(2)).getOrElse(fail("missing unmatched probe row")) shouldBe
      ((Some(2), true, false, false, true))
    rows.find(_._1.contains(3)).getOrElse(fail("missing unmatched probe row")) shouldBe
      ((Some(3), true, false, false, true))
    rows.find(_._1.contains(4)).getOrElse(fail("missing matched row")) shouldBe
      ((Some(4), true, true, false, false))

    canonical(
      BatchCodec.decodeOuter(batch, AbsentSide.Right),
    ) should contain theSameElementsAs Seq(
      (Some(1), Some(10), Some(100)),
      (Some(2), Some(11), None),
      (Some(3), Some(30), None),
      (Some(4), Some(13), Some(7)),
    )
  }

  it should "never record a left build for an outer join" in {
    val left = DistCollection(Seq(1 -> 10), 2).plan
    val right = DistCollection(Seq(1 -> 20, 2 -> 30), 1).plan
    val broadcast =
      TypedJoin.leftOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.Broadcast)))
    ColumnarPlanner.lower(broadcast) match
      case Some(PhysicalOp.TypedJoin(_, _, KernelChoice.BroadcastLeftOuter, None)) => succeed
      case other => fail(s"outer join recorded a build side: $other")
    val hashed =
      TypedJoin.leftOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.ShuffleHash)))
    val unhinted = TypedJoin.leftOuter(left, right, TypedJoin.hint(None))
    val shuffleShape = "HashLeftOuter(Exchange(Scan), Exchange(Scan))"
    ColumnarPlanner.lower(hashed) match
      case Some(
            PhysicalOp.TypedJoin(
              PhysicalOp.Exchange(_),
              PhysicalOp.Exchange(_),
              KernelChoice.HashLeftOuter,
              None,
            ),
          ) =>
        succeed
      case other => fail(s"shuffle left outer did not exchange both sides: $other")
    ColumnarPlanner.lower(unhinted).map(_.shape) shouldBe Some(shuffleShape)
    val sortMerge = Seq(
      TypedJoin.leftOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge))) ->
        "SortMergeLeftOuter(Exchange(Scan), Exchange(Scan))",
      TypedJoin.rightOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge))) ->
        "SortMergeRightOuter(Exchange(Scan), Exchange(Scan))",
      TypedJoin.fullOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge))) ->
        "SortMergeFullOuter(Exchange(Scan), Exchange(Scan))",
    )
    sortMerge.foreach { case (plan, shape) =>
      ColumnarPlanner.lower(plan).map(_.shape) shouldBe Some(shape)
    }
  }

  behavior of "shuffle-hash left outer join"

  it should "record an absence bit on the right value after the exchange" in {
    val probe = com.ewoodbury.scarlet.columnar.NullableCodec.nullableIntPairs(
      Seq(
        (Some(1), Some(10)),
        (Some(2), Some(20)),
        (None, Some(7)),
        (Some(4), Some(40)),
      ),
    )
    val build = com.ewoodbury.scarlet.columnar.NullableCodec.nullableIntPairs(
      Seq((Some(1), Some(100)), (None, Some(99)), (Some(8), Some(80))),
    )
    val parts = ColumnPipeline.hashLeftOuterJoin(
      Vector(probe),
      Vector(build),
      numPartitions = 4,
      parallelism = 4,
      batchSize = 8,
      ScarletConf.get.broadcastBuildBudgetBytes,
    )
    parts.length shouldBe 4
    val rows = parts.zipWithIndex.flatMap { (batch, part) =>
      val keys = BatchColumns.int32(batch, 0)
      val left = BatchColumns.int32(batch, 1)
      val right = BatchColumns.int32(batch, 2)
      (0 until batch.length).map { row =>
        keys.isAbsent(row) shouldBe false
        val key = if (keys.isValid(row)) Some(keys.values(row)) else None
        (
          part,
          key,
          left.isValid(row),
          right.isValid(row),
          left.isAbsent(row),
          right.isAbsent(row),
        )
      }
    }
    rows.find(_._2.contains(1)).getOrElse(fail("missing matched row")) shouldBe
      ((Math.floorMod(1, 4), Some(1), true, true, false, false))
    rows.find(_._2.contains(2)).getOrElse(fail("missing unmatched probe row")) shouldBe
      ((Math.floorMod(2, 4), Some(2), true, false, false, true))
    rows.find(_._2.contains(4)).getOrElse(fail("missing unmatched key 4")) shouldBe
      ((0, Some(4), true, false, false, true))
    rows.find(_._2.isEmpty).getOrElse(fail("missing null probe key")) shouldBe
      ((0, Option.empty[Int], true, false, false, true))
    rows.exists(_._2.contains(8)) shouldBe false
    val unmatched = parts.lift(Math.floorMod(2, 4)).getOrElse(fail("missing partition"))
    canonical(
      BatchCodec.decodeOuter(unmatched, AbsentSide.Right),
    ) should contain theSameElementsAs Seq(
      (Some(2), Some(20), None),
    )
    val carried = parts.headOption.getOrElse(fail("missing partition 0"))
    canonical(
      BatchCodec.decodeOuter(carried, AbsentSide.Right),
    ) should contain theSameElementsAs Seq(
      (None, Some(7), None),
      (Some(4), Some(40), None),
    )
  }

  "hash full outer" should "keep a null value columnar and match the row path" in {
    // Key 1 matches with a null left value. Key 2 matches with a null right value.
    // Key 3 has no partner. Key 4 is only on the right.
    /* A present pair comes first, so the source still witnesses int pairs. The null value is
     * later. */
    val left = source(Seq(Seq(2 -> 20, pair(Some(1), None), 3 -> 30)))
    val right = source(Seq(Seq(1 -> 100, pair(Some(2), None), 4 -> 40)))
    val plan =
      TypedJoin.fullOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.ShuffleHash)))
    ScarletConf.set(shuffledConf)
    ColumnarPlanner.lower(plan).map(_.shape) shouldBe Some(
      "HashFullOuter(Exchange(Scan), Exchange(Scan))",
    )
    ColumnarPlanner.tryRun(plan).isDefined shouldBe true
    val columnar = collect(plan, columnar = true)
    agree(columnar, collect(plan, columnar = false))
    containsInt(columnar, 30) shouldBe true
    containsInt(columnar, 40) shouldBe true
  }

  it should "bound each partition build table by the broadcast budget" in {
    val probe = Vector(BatchCodec.intPairs(Seq((1, 10))))
    val build = Vector(BatchCodec.intPairs(Seq((1, 100), (1, 101), (1, 102))))
    val estimate = HashJoin.retainedBuildBytes(3)
    val refused = intercept[IllegalStateException] {
      ColumnPipeline.hashLeftOuterJoin(
        probe,
        build,
        numPartitions = 4,
        parallelism = 1,
        batchSize = 8,
        buildBudgetBytes = estimate - 1,
      )
    }
    refused.getMessage should include("above the budget")
    val fitted = ColumnPipeline.hashLeftOuterJoin(
      probe,
      build,
      numPartitions = 4,
      parallelism = 1,
      batchSize = 8,
      buildBudgetBytes = estimate,
    )
    fitted.map(_.length).sum shouldBe 3
  }

  it should "decode at most the requested rows of an outer batch" in {
    val probe = BatchCodec.intPairs((0 until 8).map(index => (index, index + 10)))
    val build = BatchCodec.intPairs(Seq((0, 100)))
    val parts = ColumnPipeline.broadcastLeftOuterJoin(
      Vector(probe),
      Vector(build),
      parallelism = 1,
      ScarletConf.get.broadcastBuildBudgetBytes,
    )
    val batch = parts.headOption.getOrElse(fail("missing probe batch"))
    batch.length should be > 3
    val scan = PhysicalOp.Scan(PhysicalOp.Kind.Pairs, Seq.empty[Partition[_]])
    val op = PhysicalOp.TypedJoin(scan, scan, KernelChoice.BroadcastLeftOuter, None)
    // Outer rows share one decoder. The limit is what changes between the two calls.
    Seq(1, 3).foreach { limit =>
      ColumnMetrics.withSink(new CountingSink) {
        val decoded = ColumnarInterpreter.decodePrefixFor(
          ColumnarInterpreter.Columns.Outer(Vector(batch), AbsentSide.Right),
          limit,
          op,
        )
        decoded.length shouldBe limit
        ColumnMetrics.decodedValueCount shouldBe limit.toLong
      }
    }
  }

  it should "keep a null probe key in the result" in {
    val plan = outerPlan(
      Seq(Seq(pair(Some(1), Some(10)), pair(None, Some(7)))),
      Seq(Seq(pair(Some(1), Some(100)), pair(None, Some(9)))),
    )
    val columnar = canonical(collect(plan, columnar = true))
    columnar.exists(_._1.isEmpty) shouldBe true
    columnar should contain theSameElementsAs canonical(collect(plan, columnar = false))
  }

  "sort-merge left outer join" should "match the row path in memory and over spilled runs" in {
    val plan = TypedJoin.leftOuter(
      source(Seq(sortMergeLeftRows)),
      source(Seq(sortMergeRightRows)),
      TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)),
    )
    val budget = SortMergeRuns.retainedBytes(2) + SortMergeRuns.retainedBytes(1)
    SortMergeRuns.retainedBytes(4) + SortMergeRuns.retainedBytes(3) should be > budget

    ScarletConf.set(shuffledConf)
    SortMergeRuns.resetForTest()
    val lowered =
      ColumnarPlanner.lower(plan).getOrElse(fail("sort-merge left outer did not lower"))
    lowered.kind shouldBe PhysicalOp.Kind.Triples
    lowered.shape shouldBe "SortMergeLeftOuter(Exchange(Scan), Exchange(Scan))"
    val memory = canonical(collect(plan, columnar = true))
    val row = canonical(collect(plan, columnar = false))
    memory should contain theSameElementsAs row
    assertLeftShape(memory)
    ScarletConf.set(shuffledConf)
    val fromBits = assertOuterBits(plan, AbsentSide.Right, memory)
    assertLeftShape(fromBits)
    SortMergeRuns.filesWrittenForTest shouldBe 0L

    val spilled = withSpill(budget) { dir =>
      val rows = canonical(collectCurrent(plan))
      assertOuterBits(plan, AbsentSide.Right, rows)
      /* 96/32 covers two executions (collectCurrent and assertOuterBits's interpret). 20/8 and 2/0
       * are single executions. */
      SortMergeOuterFixture.assertSpill(dir, 96L, 32L)
      rows
    }
    spilled should contain theSameElementsAs memory
  }

  it should "emit only the preserved side when a side is empty" in {
    val noRows = DistCollection.ofIntPairs(Array.empty[Int], Array.empty[Int], 4).plan
    val left = source(Seq(spreadKeys(100, 7)))
    val right = source(Seq(spreadKeys(500, 9)))
    val budget = SortMergeRuns.retainedBytes(1)
    SortMergeRuns.retainedBytes(3) should be > budget
    val emptyLeft =
      TypedJoin.leftOuter(noRows, right, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)))
    val emptyRight =
      TypedJoin.leftOuter(left, noRows, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)))
    val both =
      TypedJoin.leftOuter(noRows, noRows, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)))

    ScarletConf.set(shuffledConf)
    canonical(collect(emptyLeft, columnar = true)).isEmpty shouldBe true
    val kept = canonical(collect(emptyRight, columnar = true))
    kept should contain theSameElementsAs canonical(collect(emptyRight, columnar = false))
    kept.count(_._1.isEmpty) shouldBe 1
    kept.forall(_._3.isEmpty) shouldBe true
    canonical(collect(both, columnar = true)).isEmpty shouldBe true

    val spilledEmptyLeft = withSpill(budget) { dir =>
      val rows = canonical(collectCurrent(emptyLeft))
      SortMergeOuterFixture.assertSpill(dir, 20L, 8L)
      rows
    }
    spilledEmptyLeft.isEmpty shouldBe true

    val spilledKept = withSpill(budget) { dir =>
      val rows = canonical(collectCurrent(emptyRight))
      assertOuterBits(emptyRight, AbsentSide.Right, rows)
      /* 40/16 covers two executions (collectCurrent and assertOuterBits's interpret). 20/8 and 2/0
       * are single executions. */
      SortMergeOuterFixture.assertSpill(dir, 40L, 16L)
      rows
    }
    spilledKept should contain theSameElementsAs kept

    val spilledBoth = withSpill(budget) { dir =>
      val rows = canonical(collectCurrent(both))
      SortMergeRuns.filesWrittenForTest shouldBe 0L
      SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      assertOuterBits(both, AbsentSide.Right, Seq.empty)
      rows
    }
    spilledBoth.isEmpty shouldBe true
  }

  it should "keep a null value columnar and match the row path" in {
    val noRows = DistCollection.ofIntPairs(Array.empty[Int], Array.empty[Int], 4).plan
    val sortShape = OuterSide.Left.shape(Plan.JoinStrategy.SortMerge)
    val cases = commonNull ++ Seq(
      "null key on the preserved side" -> (
        Seq(Seq(pair(Some(1), Some(10)), pair(None, Some(7)), 0 -> 5)),
        Seq(Seq(1 -> 100, 0 -> 50)),
      ),
      "null key on the build" -> (
        Seq(Seq(1 -> 10, 0 -> 5)),
        Seq(Seq(pair(Some(1), Some(100)), pair(None, Some(99)), 0 -> 50)),
      ),
    )
    val sortMerge = Some(Plan.JoinStrategy.SortMerge)
    runCases(shuffledConf, sortShape, sortMerge, cases, "")
    assertNullSides(noRows, shuffledConf, sortShape, sortMerge, "")
  }

  it should "publish a null value as a clear bit and a missing partner as absence" in {
    assertNullValueBits(bitJoin(Plan.JoinStrategy.SortMerge), emptySides = true)
  }

  it should "keep a null value over spilled runs" in {
    // Same key counts as the present-value spill case. A present pair stays first so the scan
    // still witnesses int pairs. One later value on each side is null. The side estimate still
    // exceeds the budget, and each equal-key group stays at the budget.
    val budget = SortMergeRuns.retainedBytes(2) + SortMergeRuns.retainedBytes(1)
    val leftRows = sortMergeLeftRows.zipWithIndex.map { (row, index) =>
      if (index == 1) then pair(Some(0), None) else row
    }
    val rightRows = sortMergeRightRows.zipWithIndex.map { (row, index) =>
      if (index == 1) then pair(Some(4), None) else row
    }
    val plan = TypedJoin.leftOuter(
      source(Seq(leftRows)),
      source(Seq(rightRows)),
      TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)),
    )
    ScarletConf.set(shuffledConf)
    ColumnarPlanner.tryRun(plan).isDefined shouldBe true
    val row = collect(plan, columnar = false)
    val spilled = withSpill(budget) { _ =>
      val rows = collectCurrent(plan)
      // One execution. The present-value case writes twice that many files.
      SortMergeRuns.filesWrittenForTest shouldBe 48L
      SortMergeRuns.mergePassesForTest shouldBe 16L
      rows
    }
    agree(spilled, row)
    containsInt(spilled, 9) shouldBe false
  }

  private def outerPlan(
      leftParts: Seq[Seq[(Int, Int)]],
      rightParts: Seq[Seq[(Int, Int)]],
  ): Plan[(Int, (Int, Option[Int]))] =
    TypedJoin.leftOuter(
      source(leftParts),
      source(rightParts),
      TypedJoin.hint(Some(Plan.JoinStrategy.Broadcast)),
    )

  override protected def bitJoin(strategy: Plan.JoinStrategy): BitJoin =
    val join: (Vector[ColumnBatch], Vector[ColumnBatch]) => Vector[ColumnBatch] = strategy match
      case Plan.JoinStrategy.Broadcast =>
        (probe, build) =>
          ColumnPipeline.broadcastLeftOuterJoin(
            probe,
            build,
            parallelism = 1,
            ScarletConf.get.broadcastBuildBudgetBytes,
          )
      case Plan.JoinStrategy.ShuffleHash => hashLeft
      case Plan.JoinStrategy.SortMerge => sortMergeLeft
    (probe, build) => join(Vector(batchOf(probe)), Vector(batchOf(build)))

  /** The broadcast kernel case joins both sides only. */
  override protected def emptyBits(strategy: Plan.JoinStrategy): Boolean =
    strategy != Plan.JoinStrategy.Broadcast

  private def sortMergeLeft(
      left: Vector[ColumnBatch],
      right: Vector[ColumnBatch],
  ): Vector[ColumnBatch] =
    ColumnPipeline.sortMergeLeftOuterJoin(
      left,
      right,
      numPartitions = 4,
      parallelism = 1,
      batchSize = 8,
    )

  private def hashLeft(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  ): Vector[ColumnBatch] =
    ColumnPipeline.hashLeftOuterJoin(
      probe,
      build,
      numPartitions = 4,
      parallelism = 1,
      batchSize = 8,
      ScarletConf.get.broadcastBuildBudgetBytes,
    )

  private def assertLeftShape(rows: Seq[(Option[Int], Option[Int], Option[Int])]): Unit =
    rows.count(row => row._1.isEmpty && row._2.contains(7) && row._3.isEmpty) shouldBe 1
    rows.exists(row => row._1.isEmpty && row._3.isDefined) shouldBe false
    rows.exists(row => row._3.contains(9)) shouldBe false
    rows.exists(row => row._1.contains(12)) shouldBe false
    rows.filter(_._1.contains(0)) should contain theSameElementsAs Seq(
      (Some(0), Some(100), Some(500)),
      (Some(0), Some(200), Some(500)),
    )
    rows.filter(_._1.contains(8)) should contain theSameElementsAs Seq(
      (Some(8), Some(400), None),
    )
    rows.count(_._1.contains(1)) shouldBe 2
