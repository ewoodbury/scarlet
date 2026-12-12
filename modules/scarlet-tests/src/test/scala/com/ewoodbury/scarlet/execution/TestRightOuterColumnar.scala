package com.ewoodbury.scarlet.execution

import java.nio.file.Path

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.{Plan, ScarletConf, TypedJoin}
import com.ewoodbury.scarlet.execution.schema.KernelChoice

import SortMergeOuterFixture.*

/**
 * Right outer join against the row-path `rightOuterJoin`. The row executor ignores the strategy
 * hint and always shuffle-hashes, so turning columnar execution off is the oracle. The preserved
 * side is the right input.
 */
@SuppressWarnings(Array("org.wartremover.warts.Null"))
class TestRightOuterColumnar extends OneSidedOuterSuite(OuterSide.Right):
  import OneSidedOuterSuite.*

  behavior of "broadcast right outer join"

  it should "follow the right input's partition count" in {
    val left = DistCollection.ofIntPairs(Array(1), Array(10), 2).plan
    val right = DistCollection.ofIntPairs(Array(1, 2), Array(10, 20), 5).plan
    val plan = TypedJoin.rightOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.Broadcast)))
    ColumnarPlanner.partitioning(plan).map(_.distribution) shouldBe Some(Distribution.Unknown(5))
  }

  it should "record an absence bit on the left value" in {
    val plan = broadcastPlan(
      Seq(Seq(1 -> 100, 4 -> 7)),
      Seq(Seq(1 -> 10, 2 -> 11, 3 -> 30, 4 -> 13)),
    )
    val (parts, absent) = published(plan)
    absent shouldBe AbsentSide.Left
    parts.length shouldBe 1
    val batch = parts.headOption.getOrElse(fail("missing probe batch"))
    val rows = validityRows(batch).map { row =>
      (row.key, row.leftValid, row.rightValid, row.leftAbsent, row.rightAbsent)
    }
    rows.find(_._1.contains(1)).getOrElse(fail("missing matched row")) shouldBe
      ((Some(1), true, true, false, false))
    rows.find(_._1.contains(2)).getOrElse(fail("missing unmatched right row")) shouldBe
      ((Some(2), false, true, true, false))
    rows.find(_._1.contains(3)).getOrElse(fail("missing unmatched right row")) shouldBe
      ((Some(3), false, true, true, false))
    rows.find(_._1.contains(4)).getOrElse(fail("missing matched row")) shouldBe
      ((Some(4), true, true, false, false))
    rows.exists(!_._3) shouldBe false
    rows.exists(_._5) shouldBe false
  }

  behavior of "shuffle-hash right outer join"

  it should "record an absence bit on the left value after the exchange" in {
    ScarletConf.set(shuffledConf)
    val plan = shufflePlan(
      Seq(Seq((1, 100), (8, 80)), Seq(pair(None, Some(99)))),
      Seq(
        Seq((1, 10), (2, 20)),
        Seq(pair(None, Some(7)), (4, 40)),
      ),
    )
    val (parts, absent) = published(plan)
    absent shouldBe AbsentSide.Left
    parts.length should be >= 4
    val rows = parts.zipWithIndex.flatMap { (batch, part) =>
      validityRows(batch).map { row =>
        (part, row.key, row.leftValid, row.rightValid, row.leftAbsent, row.rightAbsent)
      }
    }
    rows.find(_._2.contains(1)).getOrElse(fail("missing matched row")) shouldBe
      ((Math.floorMod(1, parts.length), Some(1), true, true, false, false))
    rows.find(_._2.contains(2)).getOrElse(fail("missing unmatched right row")) shouldBe
      ((Math.floorMod(2, parts.length), Some(2), false, true, true, false))
    rows.find(_._2.contains(4)).getOrElse(fail("missing unmatched key 4")) shouldBe
      ((0, Some(4), false, true, true, false))
    rows.find(_._2.isEmpty).getOrElse(fail("missing null right key")) shouldBe
      ((0, Option.empty[Int], false, true, true, false))
    rows.exists(_._2.contains(8)) shouldBe false
    rows.exists(!_._4) shouldBe false
    rows.exists(_._6) shouldBe false
    val decoded = parts.flatMap { batch =>
      canonical(BatchCodec.decodeOuter(batch, AbsentSide.Left))
    }
    decoded.exists(_._2.contains(99)) shouldBe false
    decoded.exists(_._3.contains(99)) shouldBe false
    val unmatched = parts.lift(Math.floorMod(2, parts.length)).getOrElse(fail("missing partition"))
    canonical(
      BatchCodec.decodeOuter(unmatched, AbsentSide.Left),
    ) should contain theSameElementsAs Seq(
      (Some(2), None, Some(20)),
    )
  }

  it should "decode either absent side from one three-column layout" in {
    val batch = outerBatch(
      keys = Array(1, 2, 3),
      left = Array(10, 20, 0),
      right = Array(100, 0, 30),
      leftPresent = Array(true, true, false),
      rightPresent = Array(true, false, true),
    )
    assertDecodeShapes(batch)
  }

  it should "lower sort-merge to its own node" in {
    val left = DistCollection(Seq(1 -> 10), 2).plan
    val right = DistCollection(Seq(1 -> 20, 2 -> 30), 1).plan
    ColumnarPlanner.lower(
      TypedJoin.rightOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.Broadcast))),
    ) match
      case Some(PhysicalOp.TypedJoin(_, _, KernelChoice.BroadcastRightOuter, None)) => succeed
      case other => fail(s"broadcast right outer did not lower: $other")
    val shuffleShape = "HashRightOuter(Exchange(Scan), Exchange(Scan))"
    ColumnarPlanner.lower(
      TypedJoin.rightOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.ShuffleHash))),
    ) match
      case Some(
            PhysicalOp.TypedJoin(
              PhysicalOp.Exchange(_),
              PhysicalOp.Exchange(_),
              KernelChoice.HashRightOuter,
              None,
            ),
          ) =>
        succeed
      case other => fail(s"shuffle right outer did not exchange both sides: $other")
    ColumnarPlanner
      .lower(TypedJoin.rightOuter(left, right, TypedJoin.hint(None)))
      .map(_.shape) shouldBe Some(shuffleShape)
    ColumnarPlanner
      .lower(TypedJoin.rightOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge))))
      .map(_.shape) shouldBe Some("SortMergeRightOuter(Exchange(Scan), Exchange(Scan))")
    ColumnarPlanner
      .lower(TypedJoin.fullOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge))))
      .map(_.shape) shouldBe Some("SortMergeFullOuter(Exchange(Scan), Exchange(Scan))")
  }

  "full outer and sort-merge right" should "keep a null value columnar and match the row path" in {
    // Key 1 matches with a null left value. Key 2 matches with a null right value.
    // Key 3 has no partner and is dropped by the right outer. Key 4 is only on the right.
    /* A present pair comes first, so the source still witnesses int pairs. The null value is
     * later. */
    val left = source(Seq(Seq(2 -> 20, pair(Some(1), None), 3 -> 30)))
    val right = source(Seq(Seq(1 -> 100, pair(Some(2), None), 4 -> 40)))
    val plans = Seq(
      (
        "full outer",
        TypedJoin.fullOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.ShuffleHash))),
        "HashFullOuter(Exchange(Scan), Exchange(Scan))",
      ),
      (
        "sort-merge right",
        TypedJoin.rightOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge))),
        "SortMergeRightOuter(Exchange(Scan), Exchange(Scan))",
      ),
    )
    plans.foreach { case (label, plan, shape) =>
      withClue(s"$label: ") {
        ScarletConf.set(shuffledConf)
        ColumnarPlanner.lower(plan).map(_.shape) shouldBe Some(shape)
        ColumnarPlanner.tryRun(plan).isDefined shouldBe true
        val columnar = collect(plan, columnar = true)
        agree(columnar, collect(plan, columnar = false))
        containsInt(columnar, 40) shouldBe true
      }
    }
  }

  "sort-merge right outer join" should "match the row path in memory and over spilled runs" in {
    val plan = TypedJoin.rightOuter(
      source(Seq(sortMergeLeftRows)),
      source(Seq(sortMergeRightRows)),
      TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)),
    )
    val budget = SortMergeRuns.retainedBytes(2) + SortMergeRuns.retainedBytes(1)
    SortMergeRuns.retainedBytes(4) + SortMergeRuns.retainedBytes(3) should be > budget

    ScarletConf.set(shuffledConf)
    SortMergeRuns.resetForTest()
    val lowered =
      ColumnarPlanner.lower(plan).getOrElse(fail("sort-merge right outer did not lower"))
    lowered.kind shouldBe PhysicalOp.Kind.Triples
    lowered.shape shouldBe "SortMergeRightOuter(Exchange(Scan), Exchange(Scan))"
    val memory = canonical(collect(plan, columnar = true))
    val row = canonical(collect(plan, columnar = false))
    memory should contain theSameElementsAs row
    assertRightShape(memory)
    ScarletConf.set(shuffledConf)
    val fromBits = assertOuterBits(plan, AbsentSide.Left, memory)
    assertRightShape(fromBits)
    SortMergeRuns.filesWrittenForTest shouldBe 0L

    val spilled = withSpill(budget) { dir =>
      val rows = canonical(collectCurrent(plan))
      assertOuterBits(plan, AbsentSide.Left, rows)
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
      TypedJoin.rightOuter(noRows, right, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)))
    val emptyRight =
      TypedJoin.rightOuter(left, noRows, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)))
    val both =
      TypedJoin.rightOuter(noRows, noRows, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)))

    ScarletConf.set(shuffledConf)
    val kept = canonical(collect(emptyLeft, columnar = true))
    kept should contain theSameElementsAs canonical(collect(emptyLeft, columnar = false))
    kept.count(_._1.isEmpty) shouldBe 1
    kept.forall(_._2.isEmpty) shouldBe true
    canonical(collect(emptyRight, columnar = true)).isEmpty shouldBe true
    canonical(collect(both, columnar = true)).isEmpty shouldBe true

    val spilledKept = withSpill(budget) { dir =>
      val rows = canonical(collectCurrent(emptyLeft))
      assertOuterBits(emptyLeft, AbsentSide.Left, rows)
      /* 40/16 covers two executions (collectCurrent and assertOuterBits's interpret). 20/8 and 2/0
       * are single executions. */
      SortMergeOuterFixture.assertSpill(dir, 40L, 16L)
      rows
    }
    spilledKept should contain theSameElementsAs kept

    val spilledEmptyRight = withSpill(budget) { dir =>
      val rows = canonical(collectCurrent(emptyRight))
      SortMergeOuterFixture.assertSpill(dir, 20L, 8L)
      rows
    }
    spilledEmptyRight.isEmpty shouldBe true

    val spilledBoth = withSpill(budget) { dir =>
      val rows = canonical(collectCurrent(both))
      SortMergeRuns.filesWrittenForTest shouldBe 0L
      SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      assertOuterBits(both, AbsentSide.Left, Seq.empty)
      rows
    }
    spilledBoth.isEmpty shouldBe true
  }

  it should "keep a null value columnar and match the row path" in {
    // Key 1 matches and the left value is null. Key 3 has no partner and is dropped.
    // Key 5 is only on the right, so the left value is absent.
    /* A present pair comes first, so the source still witnesses int pairs. The null value is
     * later. */
    val left = source(Seq(Seq(3 -> 30, pair(Some(1), None))))
    val right = source(Seq(Seq(1 -> 100, 5 -> 50)))
    val plan = TypedJoin.rightOuter(left, right, TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)))
    ColumnarPlanner.lower(plan).map(_.shape) shouldBe Some(
      "SortMergeRightOuter(Exchange(Scan), Exchange(Scan))",
    )
    ColumnarPlanner.tryRun(plan).isDefined shouldBe true
    val columnar = collect(plan, columnar = true)
    agree(columnar, collect(plan, columnar = false))
    containsInt(columnar, 30) shouldBe false
    containsInt(columnar, 50) shouldBe true
    val leftBatch = com.ewoodbury.scarlet.columnar.NullableCodec
      .nullableIntPairs(Seq((Some(1), None), (Some(3), Some(30))))
    val rightBatch = com.ewoodbury.scarlet.columnar.NullableCodec
      .nullableIntPairs(Seq((Some(1), Some(100)), (Some(5), Some(50))))
    val joined = ColumnPipeline.sortMergeRightOuterJoin(
      Vector(leftBatch),
      Vector(rightBatch),
      numPartitions = 1,
      parallelism = 1,
      batchSize = 8,
    )
    joined.flatMap(bitMarks) should contain theSameElementsAs Seq(
      "key=1 left=null right=present:100",
      "key=5 left=absent right=present:50",
    )
    SortMerge.rightOuter(leftBatch, rightBatch).length shouldBe 2
  }

  override protected def bitJoin(strategy: Plan.JoinStrategy): BitJoin =
    val width = if strategy == Plan.JoinStrategy.Broadcast then 1 else 4
    def input(rows: Seq[Row]): Plan[(Int, Int)] =
      if rows.isEmpty then
        DistCollection.ofIntPairs(Array.empty[Int], Array.empty[Int], width).plan
      else source(Seq(rows.map((key, value) => pair(key, value))))
    (probe, build) =>
      val plan = OuterSide.Right.join(input(probe), input(build), Some(strategy))
      val both = probe.nonEmpty && build.nonEmpty
      if both then ColumnarPlanner.tryRun(plan).isDefined shouldBe true
      val (parts, absent) = published(plan)
      if both then absent shouldBe AbsentSide.Left
      parts

  private def broadcastPlan(
      leftParts: Seq[Seq[(Int, Int)]],
      rightParts: Seq[Seq[(Int, Int)]],
  ): Plan[(Int, (Option[Int], Int))] =
    TypedJoin.rightOuter(
      source(leftParts),
      source(rightParts),
      TypedJoin.hint(Some(Plan.JoinStrategy.Broadcast)),
    )

  private def shufflePlan(
      leftParts: Seq[Seq[(Int, Int)]],
      rightParts: Seq[Seq[(Int, Int)]],
  ): Plan[(Int, (Option[Int], Int))] =
    TypedJoin.rightOuter(
      source(leftParts),
      source(rightParts),
      TypedJoin.hint(Some(Plan.JoinStrategy.ShuffleHash)),
    )

  /** Published `(key, left, right)` batches, after the value-column swap. */
  private def published(plan: Plan[_]): (Vector[ColumnBatch], AbsentSide) =
    val op = ColumnarPlanner.lower(plan).getOrElse(fail("right outer did not lower"))
    ColumnarInterpreter.interpret(plan, op) match
      case ColumnarInterpreter.Columns.Outer(parts, absent) => (parts, absent)
      case other => fail(s"expected an outer batch, got $other")

  /**
   * The same `(key, left, right)` batch decodes as `(Int, Option[Int])` when the right column is
   * the absent side and as `(Option[Int], Int)` when the left column is.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Product",
    ),
  )
  private def assertDecodeShapes(batch: ColumnBatch): org.scalatest.Assertion =
    val leftOuter = BatchCodec.decodeOuter(batch, AbsentSide.Right)
    val rightOuter = BatchCodec.decodeOuter(batch, AbsentSide.Left)
    val absentLeft: Any = null
    // Row 3 clears the left bit. Left-outer decode still reads that column as a present int,
    // so the clear bit stays null. Only the right column is the Option.
    leftOuter shouldBe Seq(
      (1, (10, Some(100))),
      (2, (20, None)),
      (3, (absentLeft, Some(30))),
    )
    rightOuter shouldBe Seq(
      (1, (Some(10), 100)),
      (2, (Some(20), absentLeft)),
      (3, (None, 30)),
    )
    def pairOf(row: Any): (Any, Any) =
      val values = row.asInstanceOf[Product].productElement(1).asInstanceOf[Product]
      (values.productElement(0), values.productElement(1))
    pairOf(leftOuter.headOption.getOrElse(fail("missing left outer row"))) match
      case (_: Int, _: Option[?]) => succeed
      case other => fail(s"left outer decode shape: $other")
    pairOf(rightOuter.headOption.getOrElse(fail("missing right outer row"))) match
      case (_: Option[?], _: Int) => succeed
      case other => fail(s"right outer decode shape: $other")
    pairOf(rightOuter.lift(2).getOrElse(fail("missing absent left row"))) match
      case (None, _: Int) => succeed
      case other => fail(s"right outer absence shape: $other")

  private def outerBatch(
      keys: Array[Int],
      left: Array[Int],
      right: Array[Int],
      leftPresent: Array[Boolean],
      rightPresent: Array[Boolean],
  ): ColumnBatch =
    TestOuterDecode.outerBatch(keys, left, right, leftPresent, rightPresent)

  private def assertRightShape(rows: Seq[(Option[Int], Option[Int], Option[Int])]): Unit =
    rows.count(row => row._1.isEmpty && row._2.isEmpty && row._3.contains(9)) shouldBe 1
    rows.exists(row => row._2.contains(7)) shouldBe false
    rows.exists(row => row._1.contains(8)) shouldBe false
    rows.filter(_._1.contains(12)) should contain theSameElementsAs Seq(
      (Some(12), None, Some(700)),
    )
    rows.filter(_._1.contains(0)) should contain theSameElementsAs Seq(
      (Some(0), Some(100), Some(500)),
      (Some(0), Some(200), Some(500)),
    )
    rows.count(_._1.contains(1)) shouldBe 2
