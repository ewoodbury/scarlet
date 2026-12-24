package com.ewoodbury.scarlet.execution

import java.nio.file.Path

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.NullableCodec
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Plan, TypedJoin}
import com.ewoodbury.scarlet.execution.schema.KernelChoice

import SortMergeOuterFixture.*

/**
 * The left or right outer join, named by the side it keeps. A case is written once as (preserved,
 * other) inputs. [[join]] puts them where the join expects them, and [[oriented]] reads a
 * canonical (key, left, right) row back as (key, preserved, other).
 */
enum OuterSide(val label: String, name: String, val absent: AbsentSide):
  case Left extends OuterSide("left outer", "Left", AbsentSide.Right)
  case Right extends OuterSide("right outer", "Right", AbsentSide.Left)

  def join(
      preserved: Plan[(Int, Int)],
      other: Plan[(Int, Int)],
      strategy: Option[Plan.JoinStrategy],
  ): Plan[?] = this match
    case Left => TypedJoin.leftOuter(preserved, other, TypedJoin.hint(strategy))
    case Right => TypedJoin.rightOuter(other, preserved, TypedJoin.hint(strategy))

  /** The join over (left, right) inputs as written, whichever side it keeps. */
  def byInputs(
      left: Plan[(Int, Int)],
      right: Plan[(Int, Int)],
      strategy: Option[Plan.JoinStrategy],
  ): Plan[?] = this match
    case Left => TypedJoin.leftOuter(left, right, TypedJoin.hint(strategy))
    case Right => TypedJoin.rightOuter(left, right, TypedJoin.hint(strategy))

  /** The kernel each strategy records. Sort-merge lowers to its own node. */
  def kernel(strategy: Plan.JoinStrategy): KernelChoice = (this, strategy) match
    case (Left, Plan.JoinStrategy.Broadcast) => KernelChoice.BroadcastLeftOuter
    case (Right, Plan.JoinStrategy.Broadcast) => KernelChoice.BroadcastRightOuter
    case (Left, _) => KernelChoice.HashLeftOuter
    case (Right, _) => KernelChoice.HashRightOuter

  def shape(strategy: Plan.JoinStrategy): String = strategy match
    case Plan.JoinStrategy.Broadcast => s"Broadcast${name}Outer(Scan, Scan)"
    case Plan.JoinStrategy.ShuffleHash => s"Hash${name}Outer(Exchange(Scan), Exchange(Scan))"
    case Plan.JoinStrategy.SortMerge => s"SortMerge${name}Outer(Exchange(Scan), Exchange(Scan))"

  def oriented(
      row: (Option[Int], Option[Int], Option[Int]),
  ): (Option[Int], Option[Int], Option[Int]) =
    this match
      case Left => row
      case Right => (row._1, row._3, row._2)

  /** [[bitMarks]] text for one row, with the preserved and other marks in join order. */
  def marks(key: String, preserved: String, other: String): String = this match
    case Left => s"key=$key left=$preserved right=$other"
    case Right => s"key=$key left=$other right=$preserved"

  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  def outerRow(key: Option[Int], preserved: Any, other: Any): Any = this match
    case Left => SortMergeOuterFixture.outerRow(key, preserved, other)
    case Right => SortMergeOuterFixture.outerRow(key, other, preserved)

/**
 * Broadcast, shuffle-hash, and sort-merge cases that the left and right outer suites share. Each
 * case is written once, in (preserved, other) order where the data is mirrored, and runs for the
 * suite's [[OuterSide]].
 */
@SuppressWarnings(Array("org.wartremover.warts.Null"))
abstract class OneSidedOuterSuite(side: OuterSide) extends OuterColumnarSuite(side.label):
  import OneSidedOuterSuite.*

  /**
   * The suite's (probe rows, build rows) join for [[assertNullValueBits]]. The probe is the
   * preserved input.
   */
  protected def bitJoin(strategy: Plan.JoinStrategy): BitJoin

  /** Whether [[assertNullValueBits]] also joins an empty probe and an empty build. */
  protected def emptyBits(strategy: Plan.JoinStrategy): Boolean = true

  /**
   * The suite's pins on the sort-merge rows of [[sortMergeLeftRows]] and [[sortMergeRightRows]].
   */
  protected def assertSortMergeShape(rows: Seq[(Option[Int], Option[Int], Option[Int])]): Unit

  for strategy <- Seq(Plan.JoinStrategy.Broadcast, Plan.JoinStrategy.ShuffleHash) do
    val broadcast = strategy == Plan.JoinStrategy.Broadcast
    val subject = s"${if broadcast then "broadcast" else "shuffle-hash"} ${side.label} join"
    val shape = side.shape(strategy)
    val hints =
      if broadcast then Seq("" -> Some(strategy))
      else Seq("shuffle-hash" -> Some(strategy), "absent hint" -> Option.empty[Plan.JoinStrategy])
    def conf: EngineConfig = if broadcast then runningConf else shuffledConf
    val width = if broadcast then 1 else 4

    subject should "match the row path for matched, unmatched, duplicate, and null-key rows" in {
      hints.foreach { case (hint, chosen) =>
        (if broadcast then broadcastCases else shuffleCases).foreach { rowCase =>
          withClue(s"$hint ${rowCase.label}: ") {
            EngineConfig.set(conf)
            if !broadcast then
              rowCase.preserved.length should be >= 4
              rowCase.other.length should be >= 4
            val plan = side.join(source(rowCase.preserved), source(rowCase.other), chosen)
            PhysicalPlanner.lower(plan).map(_.shape) shouldBe Some(shape)
            val columnar = canonical(collect(plan, columnar = true))
            columnar should contain theSameElementsAs canonical(collect(plan, columnar = false))
            rowCase.check(columnar.map(side.oriented))
          }
        }
      }
    }

    it should "match the row path when either side is empty" in {
      val (present, noRows) =
        if broadcast then
          (
            DatasetPlans.ofIntPairs(Array(1, 2), Array(10, 20), 2),
            DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 3),
          )
        else
          (
            DatasetPlans.ofIntPairs(Array(1, 2, 3, 4), Array(10, 20, 30, 40), 4),
            DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 4),
          )
      // The shuffle-hash case runs under the suite's default conf and the four-partition conf.
      (if broadcast then Seq(runningConf) else Seq(runningConf, shuffledConf)).foreach { chosen =>
        EngineConfig.set(chosen)
        assertEmptySides(present.plan, noRows.plan, strategy)
      }
    }

    it should "keep a null value columnar and match the row path" in {
      val noRows = DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], width).plan
      val cases =
        if broadcast then commonNull :+ droppedNull
        else commonNull :+ droppedNull :+ duplicateNullProbe
      hints.foreach { case (hint, chosen) =>
        runCases(conf, shape, chosen, cases, hint)
        assertNullSides(noRows, conf, shape, chosen, hint)
      }
    }

    it should "publish a null value as a clear bit and a missing partner as absence" in {
      EngineConfig.set(conf)
      assertNullValueBits(bitJoin(strategy), emptyBits(strategy))
    }

  private val sortMerge = Some(Plan.JoinStrategy.SortMerge)

  s"sort-merge ${side.label} join" should "match the row path in memory and over spilled runs" in {
    val plan =
      side.byInputs(source(Seq(sortMergeLeftRows)), source(Seq(sortMergeRightRows)), sortMerge)
    val budget = SortMergeRuns.retainedBytes(2) + SortMergeRuns.retainedBytes(1)
    SortMergeRuns.retainedBytes(4) + SortMergeRuns.retainedBytes(3) should be > budget

    EngineConfig.set(shuffledConf)
    SortMergeRuns.resetForTest()
    val lowered =
      PhysicalPlanner.lower(plan).getOrElse(fail(s"sort-merge ${side.label} did not lower"))
    lowered.kind shouldBe PhysicalOp.Kind.Triples
    lowered.shape shouldBe side.shape(Plan.JoinStrategy.SortMerge)
    val memory = canonical(collect(plan, columnar = true))
    val row = canonical(collect(plan, columnar = false))
    memory should contain theSameElementsAs row
    assertSortMergeShape(memory)
    EngineConfig.set(shuffledConf)
    val fromBits = assertOuterBits(plan, side.absent, memory)
    assertSortMergeShape(fromBits)
    SortMergeRuns.filesWrittenForTest shouldBe 0L

    val spilled = withSpill(budget) { dir =>
      val rows = canonical(collectCurrent(plan))
      assertOuterBits(plan, side.absent, rows)
      /* 96/32 covers two executions (collectCurrent and assertOuterBits's interpret). 20/8 and 2/0
       * are single executions. */
      SortMergeOuterFixture.assertSpill(dir, 96L, 32L)
      rows
    }
    spilled should contain theSameElementsAs memory
  }

  it should "emit only the preserved side when a side is empty" in {
    val noRows = DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 4).plan
    val left = source(Seq(spreadKeys(100, 7)))
    val right = source(Seq(spreadKeys(500, 9)))
    val budget = SortMergeRuns.retainedBytes(1)
    SortMergeRuns.retainedBytes(3) should be > budget
    val emptyLeft = side.byInputs(noRows, right, sortMerge)
    val emptyRight = side.byInputs(left, noRows, sortMerge)
    val both = side.byInputs(noRows, noRows, sortMerge)
    // An empty preserved input drops everything. An empty other input keeps the preserved rows.
    val (dropped, kept) = side match
      case OuterSide.Left => (emptyLeft, emptyRight)
      case OuterSide.Right => (emptyRight, emptyLeft)

    EngineConfig.set(shuffledConf)
    canonical(collect(dropped, columnar = true)).isEmpty shouldBe true
    val keptRows = canonical(collect(kept, columnar = true))
    keptRows should contain theSameElementsAs canonical(collect(kept, columnar = false))
    keptRows.count(_._1.isEmpty) shouldBe 1
    keptRows.forall(row => side.oriented(row)._3.isEmpty) shouldBe true
    canonical(collect(both, columnar = true)).isEmpty shouldBe true

    val spilledDropped = withSpill(budget) { dir =>
      val rows = canonical(collectCurrent(dropped))
      SortMergeOuterFixture.assertSpill(dir, 20L, 8L)
      rows
    }
    spilledDropped.isEmpty shouldBe true

    val spilledKept = withSpill(budget) { dir =>
      val rows = canonical(collectCurrent(kept))
      assertOuterBits(kept, side.absent, rows)
      /* 40/16 covers two executions (collectCurrent and assertOuterBits's interpret). 20/8 and 2/0
       * are single executions. */
      SortMergeOuterFixture.assertSpill(dir, 40L, 16L)
      rows
    }
    spilledKept should contain theSameElementsAs keptRows

    val spilledBoth = withSpill(budget) { dir =>
      val rows = canonical(collectCurrent(both))
      SortMergeRuns.filesWrittenForTest shouldBe 0L
      SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      assertOuterBits(both, side.absent, Seq.empty)
      rows
    }
    spilledBoth.isEmpty shouldBe true
  }

  it should "keep a null value columnar and match the row path" in {
    val noRows = DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 4).plan
    val sortShape = side.shape(Plan.JoinStrategy.SortMerge)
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
    runCases(shuffledConf, sortShape, sortMerge, cases, "")
    assertNullSides(noRows, shuffledConf, sortShape, sortMerge, "")
  }

  it should "publish a null value as a clear bit and a missing partner as absence" in {
    EngineConfig.set(shuffledConf)
    assertNullValueBits(
      bitJoin(Plan.JoinStrategy.SortMerge),
      emptyBits(Plan.JoinStrategy.SortMerge),
    )
  }

  s"${side.label} join lowering" should "record no build side and give each strategy its own node" in {
    val left = DatasetPlans.fromIterable(Seq(1 -> 10), 2).plan
    val right = DatasetPlans.fromIterable(Seq(1 -> 20, 2 -> 30), 1).plan
    def lowered(strategy: Option[Plan.JoinStrategy]): Option[PhysicalOp] =
      PhysicalPlanner.lower(side.byInputs(left, right, strategy))
    lowered(Some(Plan.JoinStrategy.Broadcast)) match
      case Some(PhysicalOp.TypedJoin(_, _, kernel, None, _))
          if kernel == side.kernel(Plan.JoinStrategy.Broadcast) =>
        succeed
      case other => fail(s"broadcast ${side.label} recorded a build side: $other")
    lowered(Some(Plan.JoinStrategy.ShuffleHash)) match
      case Some(
            PhysicalOp.TypedJoin(PhysicalOp.Exchange(_), PhysicalOp.Exchange(_), kernel, None, _),
          ) if kernel == side.kernel(Plan.JoinStrategy.ShuffleHash) =>
        succeed
      case other => fail(s"shuffle ${side.label} did not exchange both sides: $other")
    lowered(None).map(_.shape) shouldBe Some(side.shape(Plan.JoinStrategy.ShuffleHash))
    val sortMerge = TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge))
    Seq(
      TypedJoin.leftOuter(left, right, sortMerge) ->
        "SortMergeLeftOuter(Exchange(Scan), Exchange(Scan))",
      TypedJoin.rightOuter(left, right, sortMerge) ->
        "SortMergeRightOuter(Exchange(Scan), Exchange(Scan))",
      TypedJoin.fullOuter(left, right, sortMerge) ->
        "SortMergeFullOuter(Exchange(Scan), Exchange(Scan))",
    ).foreach { case (plan, shape) =>
      PhysicalPlanner.lower(plan).map(_.shape) shouldBe Some(shape)
    }
  }

  /**
   * Each case against the row path through [[agreeJoin]]. A null key on the build side must not
   * surface its value 99.
   */
  protected def runCases(
      conf: EngineConfig,
      shape: String,
      strategy: Option[Plan.JoinStrategy],
      cases: Seq[(String, Parts)],
      hint: String,
  ): Unit =
    cases.foreach { case (label, (preserved, other)) =>
      val prefix = if hint.isEmpty then s"$label: " else s"$hint $label: "
      val plan = side.join(source(preserved), source(other), strategy)
      val forbid =
        if label.contains("dropped null build") || label.contains("on the build") then Some(99)
        else None
      val _ = agreeJoin(prefix, conf, plan, shape, forbid, emptyTotal = false)
    }

  /** An empty build keeps a null probe value. An empty probe drops a null build value. */
  protected def assertNullSides(
      noRows: Plan[(Int, Int)],
      conf: EngineConfig,
      shape: String,
      strategy: Option[Plan.JoinStrategy],
      hint: String,
  ): Unit =
    val prefix = if hint.isEmpty then "" else s"$hint "
    /* A present pair comes first, so the source still witnesses int pairs. The null value is
     * later. */
    val nullProbe = source(
      Seq(Seq(pair(Some(2), Some(0)), pair(Some(1), None), pair(None, Some(7)))),
    )
    val nullBuild = source(Seq(Seq(pair(Some(0), Some(0)), pair(Some(1), None))))
    val _ = agreeJoin(
      s"${prefix}empty build keeps a null probe value: ",
      conf,
      side.join(nullProbe, noRows, strategy),
      shape,
      None,
      emptyTotal = false,
    )
    val _ = agreeJoin(
      s"${prefix}empty probe drops a null build value: ",
      conf,
      side.join(noRows, nullBuild, strategy),
      shape,
      None,
      emptyTotal = true,
    )

  private def assertEmptySides(
      present: Plan[(Int, Int)],
      noRows: Plan[(Int, Int)],
      strategy: Plan.JoinStrategy,
  ): Unit =
    val emptyBuild = side.join(present, noRows, Some(strategy))
    val emptyProbe = side.join(noRows, present, Some(strategy))
    PhysicalPlanner.lower(emptyBuild).map(_.shape) shouldBe Some(side.shape(strategy))
    PhysicalPlanner.lower(emptyProbe).map(_.shape) shouldBe Some(side.shape(strategy))
    canonical(collect(emptyBuild, columnar = true)) should contain theSameElementsAs canonical(
      collect(emptyBuild, columnar = false),
    )
    canonical(collect(emptyProbe, columnar = true)) shouldBe empty
    canonical(collect(emptyProbe, columnar = false)) shouldBe empty

  /**
   * A null value is a clear bit and a missing partner is absence, in the published batches and in
   * the decoded rows. With [[emptyBits]], an empty probe publishes nothing and an empty build
   * keeps each probe row with an absent partner.
   */
  protected def assertNullValueBits(join: BitJoin, emptySides: Boolean): Unit =
    val parts = join(bitProbe, bitBuild)
    parts.flatMap(bitMarks) should contain theSameElementsAs Seq(
      side.marks("1", "null", "present:100"),
      side.marks("2", "present:20", "null"),
      side.marks("3", "present:30", "absent"),
      side.marks("null", "present:7", "absent"),
      side.marks("0", "present:0", "present:0"),
      side.marks("4", "present:40", "present:0"),
      side.marks("5", "present:0", "absent"),
    )
    agree(decoded(parts), expectedNullBits)
    if emptySides then
      val emptyProbe = join(Seq.empty, bitBuild)
      emptyProbe.map(_.length).sum shouldBe 0
      JoinDigest.fromOuter(decoded(emptyProbe)).total shouldBe 0L
      join(emptyBuildProbe, Seq.empty).flatMap(bitMarks) should contain theSameElementsAs Seq(
        side.marks("1", "null", "absent"),
        side.marks("2", "present:0", "absent"),
        side.marks("null", "present:7", "absent"),
      )

  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def decoded(parts: Vector[ColumnBatch]): Seq[Any] =
    parts.flatMap(batch => BatchCodec.decodeOuter(batch, side.absent))

  /**
   * Hand-built rows for the bit case. A null value is a bare null, which [[JoinDigest]] classifies
   * the same way as `Some(null)` from [[BatchCodec.optionalInt]]. A missing partner is `None`. A
   * present `0` stays boxed so it is not that null. Tuple `==` would unbox the null.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def expectedNullBits: Seq[Any] =
    Seq(
      side.outerRow(Some(1), null, Int.box(100)),
      side.outerRow(Some(2), Int.box(20), null),
      side.outerRow(Some(3), Int.box(30), None),
      side.outerRow(None, Int.box(7), None),
      side.outerRow(Some(0), Int.box(0), Int.box(0)),
      side.outerRow(Some(4), Int.box(40), Int.box(0)),
      side.outerRow(Some(5), Int.box(0), None),
    )

object OneSidedOuterSuite:

  type Parts = (Seq[Seq[(Int, Int)]], Seq[Seq[(Int, Int)]])
  type Row = (Option[Int], Option[Int])
  type BitJoin = (Seq[Row], Seq[Row]) => Vector[ColumnBatch]
  type Oriented = Seq[(Option[Int], Option[Int], Option[Int])]

  /**
   * One row-path case in (preserved, other) order, with any extra check on (key, preserved,
   * other).
   */
  final case class RowCase(
      label: String,
      preserved: Seq[Seq[(Int, Int)]],
      other: Seq[Seq[(Int, Int)]],
      check: Oriented => Unit = _ => (),
  )

  private def nullPreservedKeyKept(rows: Oriented): Unit =
    assert(rows.exists(row => row._1.isEmpty && row._3.isEmpty && row._2.contains(7)))

  private def nullOtherKeyNeverMatches(rows: Oriented): Unit =
    assert(!rows.exists(_._2.contains(99)))
    assert(rows.exists(row => row._1.contains(0) && row._3.contains(5) && row._2.contains(50)))

  /**
   * Broadcast inputs. The first four were the left suite's, the rest the right suite's, mirrored.
   */
  val broadcastCases: Seq[RowCase] = Seq(
    RowCase("matches", Seq(Seq(1 -> 10, 2 -> 20)), Seq(Seq(1 -> 100, 2 -> 200))),
    RowCase(
      "unmatched preserved rows",
      Seq(Seq(1 -> 10, 2 -> 20, 4 -> 40)),
      Seq(Seq(1 -> 100, 3 -> 30)),
    ),
    RowCase(
      "duplicate keys",
      Seq(Seq(1 -> 10, 1 -> 11), Seq(2 -> 20)),
      Seq(Seq(1 -> 100, 1 -> 101, 2 -> 200)),
    ),
    RowCase(
      "null keys on both sides",
      Seq(
        Seq(pair(Some(1), Some(10)), pair(None, Some(4))),
        Seq(pair(None, Some(5)), pair(Some(2), Some(20))),
      ),
      Seq(
        Seq(pair(Some(1), Some(100)), pair(None, Some(9))),
        Seq(pair(None, Some(8)), pair(Some(3), Some(30))),
      ),
    ),
    RowCase(
      "matches, larger preserved values",
      Seq(Seq(1 -> 100, 2 -> 200)),
      Seq(Seq(1 -> 10, 2 -> 20)),
    ),
    RowCase(
      "unmatched preserved rows beside an unmatched other row",
      Seq(Seq(1 -> 100, 2 -> 20, 4 -> 40)),
      Seq(Seq(1 -> 10, 3 -> 30)),
    ),
    RowCase(
      "duplicate keys in one preserved partition",
      Seq(Seq(1 -> 100, 1 -> 101, 2 -> 200)),
      Seq(Seq(1 -> 10, 1 -> 11), Seq(2 -> 20)),
    ),
    RowCase(
      "null preserved key kept with no partner",
      Seq(Seq(pair(Some(1), Some(100)), pair(None, Some(7)))),
      Seq(Seq(pair(Some(1), Some(10)))),
      nullPreservedKeyKept,
    ),
    RowCase(
      "null other key never matches",
      Seq(Seq(pair(Some(0), Some(50)), pair(Some(1), Some(100)))),
      Seq(Seq(pair(Some(0), Some(5)), pair(None, Some(99)))),
      nullOtherKeyNeverMatches,
    ),
  )

  /**
   * Four-partition inputs. The first four were the left suite's, the rest the right suite's,
   * mirrored.
   */
  val shuffleCases: Seq[RowCase] = Seq(
    RowCase(
      "matches",
      Seq(Seq(1 -> 10, 2 -> 20), Seq(3 -> 30), Seq.empty[(Int, Int)], Seq(4 -> 40)),
      Seq(Seq(1 -> 100), Seq(2 -> 200), Seq(3 -> 300), Seq(4 -> 400)),
    ),
    RowCase(
      "unmatched preserved rows",
      Seq(Seq(1 -> 10), Seq(2 -> 20), Seq(4 -> 40), Seq(6 -> 60)),
      Seq(Seq(1 -> 100), Seq.empty[(Int, Int)], Seq(3 -> 30), Seq.empty[(Int, Int)]),
    ),
    RowCase(
      "duplicate keys",
      Seq(Seq(1 -> 10, 1 -> 11), Seq(2 -> 20), Seq.empty[(Int, Int)], Seq(1 -> 12)),
      Seq(Seq(1 -> 100, 1 -> 101), Seq.empty[(Int, Int)], Seq(2 -> 200), Seq(2 -> 201)),
    ),
    RowCase(
      "null preserved key across four partitions",
      Seq(
        Seq(pair(Some(1), Some(10))),
        Seq(pair(None, Some(7))),
        Seq(pair(Some(5), Some(50))),
        Seq(pair(Some(2), Some(20)), pair(Some(1), Some(11))),
      ),
      Seq(
        Seq(pair(Some(1), Some(100))),
        Seq(pair(None, Some(99))),
        Seq(pair(Some(3), Some(30))),
        Seq(pair(Some(1), Some(101)), pair(None, Some(98))),
      ),
      rows =>
        assert(rows.exists(_._1.isEmpty))
        assert(!rows.exists(_._3.contains(99)))
        assert(!rows.exists(_._3.contains(98))),
    ),
    RowCase(
      "matches, larger preserved values",
      Seq(Seq(1 -> 100, 2 -> 200), Seq.empty[(Int, Int)], Seq(3 -> 300), Seq(4 -> 400)),
      Seq(Seq(1 -> 10), Seq(2 -> 20), Seq(3 -> 30), Seq(4 -> 40)),
    ),
    RowCase(
      "unmatched preserved rows beside an unmatched other row",
      Seq(Seq(1 -> 100), Seq(2 -> 20), Seq(4 -> 40), Seq(6 -> 60)),
      Seq(Seq(1 -> 10), Seq.empty[(Int, Int)], Seq(3 -> 30), Seq.empty[(Int, Int)]),
    ),
    RowCase(
      "duplicate keys, preserved side spread",
      Seq(Seq(1 -> 100, 1 -> 101), Seq(2 -> 200), Seq.empty[(Int, Int)], Seq(1 -> 102)),
      Seq(Seq(1 -> 10, 1 -> 11), Seq.empty[(Int, Int)], Seq(2 -> 20), Seq(2 -> 21)),
    ),
    RowCase(
      "null preserved key kept with no partner",
      Seq(
        Seq(pair(Some(1), Some(100))),
        Seq(pair(None, Some(7))),
        Seq(pair(Some(3), Some(30))),
        Seq(pair(Some(1), Some(101))),
      ),
      Seq(
        Seq(pair(Some(1), Some(10))),
        Seq(pair(None, Some(99))),
        Seq(pair(Some(5), Some(50))),
        Seq.empty[(Int, Int)],
      ),
      rows =>
        nullPreservedKeyKept(rows)
        assert(!rows.exists(_._3.contains(99))),
    ),
    RowCase(
      "null other key never matches",
      Seq(
        Seq(pair(Some(0), Some(50))),
        Seq(pair(Some(1), Some(100))),
        Seq.empty[(Int, Int)],
        Seq(pair(Some(2), Some(200))),
      ),
      Seq(
        Seq(pair(Some(0), Some(5))),
        Seq(pair(None, Some(99))),
        Seq.empty[(Int, Int)],
        Seq(pair(Some(2), Some(20))),
      ),
      nullOtherKeyNeverMatches,
    ),
  )

  /** Null-value rows shared by broadcast, shuffle-hash, and sort-merge. */
  val commonNull: Seq[(String, Parts)] =
    Seq(
      "null probe value" -> (
        Seq(Seq(pair(Some(2), Some(20)), pair(Some(1), None))),
        Seq(Seq(1 -> 100, 2 -> 200)),
      ),
      "null build value" -> (
        Seq(Seq(1 -> 10, 2 -> 20)),
        Seq(Seq(pair(Some(2), Some(200)), pair(Some(1), None))),
      ),
      "missing partner" -> (
        Seq(Seq(1 -> 10, 2 -> 20)),
        Seq(Seq(1 -> 100)),
      ),
      "real zero" -> (
        Seq(Seq(pair(Some(1), Some(0)), pair(Some(3), Some(0)))),
        Seq(Seq(pair(Some(1), Some(0)))),
      ),
    )

  val droppedNull: (String, Parts) =
    "null probe key and dropped null build key" -> (
      Seq(Seq(pair(Some(1), Some(10)), pair(None, Some(7)), 0 -> 5)),
      Seq(Seq(pair(Some(1), Some(100)), pair(None, Some(99)), 0 -> 50)),
    )

  val duplicateNullProbe: (String, Parts) =
    "duplicate key with a null probe value" -> (
      Seq(Seq(1 -> 10, pair(Some(1), None))),
      Seq(Seq(1 -> 100, 1 -> 101)),
    )

  /**
   * Probe (preserved) rows for the bit case. A present pair comes first so a source witnesses int
   * pairs.
   */
  val bitProbe: Seq[Row] = Seq(
    (Some(2), Some(20)),
    (Some(1), None),
    (Some(3), Some(30)),
    (None, Some(7)),
    (Some(0), Some(0)),
    (Some(4), Some(40)),
    (Some(5), Some(0)),
  )

  val bitBuild: Seq[Row] = Seq(
    (Some(1), Some(100)),
    (Some(2), None),
    (None, Some(99)),
    (Some(0), Some(0)),
    (Some(4), Some(0)),
    (Some(8), Some(80)),
  )

  /** Probe rows joined against an empty build. */
  val emptyBuildProbe: Seq[Row] = Seq((Some(2), Some(0)), (Some(1), None), (None, Some(7)))

  /** The nullable int-pair batch the kernel-level bit joins read. */
  def batchOf(rows: Seq[Row]): ColumnBatch = NullableCodec.nullableIntPairs(rows)
