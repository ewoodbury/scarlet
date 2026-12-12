package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.{Plan, ScarletConf, TypedJoin}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * The long and string outer join suites share their plan shape, row-path oracle, and outer-column
 * read. Each case is registered once here for the suite's key type, in [[OuterColumnarSuite]]
 * setup. The per-kind differences are abstract members: the kernel kind and shape prefix, the
 * spill counters, the key encoding for the partition check, the budget-message text, the pair and
 * batch builders, and the decode helper. A null value stays on the row path. A missing partner is
 * an absence bit. Order is not part of the contract.
 */
abstract class KeyedOuterJoinSuite[K, V](joinName: String)
    extends OuterColumnarSuite(joinName)
    with RowPathSupport:

  /** The suite's subject, e.g. "long outer join". */
  protected def suiteLabel: String = s"$joinName outer join"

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

  protected def resetHashSpill(): Unit

  /** The kernel kind this suite lowers to, and a triples kind it must not be confused with. */
  protected def outerKind: PhysicalOp.Kind
  protected def triplesKind: PhysicalOp.Kind

  /** The node-name prefix of a lowered shape, e.g. "Long". */
  protected def shapePrefix: String

  /** The key cell of one row, its partition hash, and any extra per-row pin. */
  protected def keyValid(batch: ColumnBatch, row: Int): Boolean
  protected def keyHashAt(batch: ColumnBatch, row: Int): Int
  protected def checkKeyRow(side: String, batch: ColumnBatch, row: Int): Unit = ()

  /** The suite's hash-join spill counters. */
  protected def hashSpillFiles(): Long
  protected def hashSpillDir(): String

  /** The kernel-level calls the null-value and empty-probe cases pin. */
  protected def kernelHashLeftOuter(clear: ColumnBatch, present: ColumnBatch): Unit
  protected def kernelBroadcastLeftOuter(
      probes: Vector[ColumnBatch],
      build: ColumnBatch,
      buildBudgetBytes: Long,
  ): Vector[ColumnBatch]
  protected def kernelSortMergeLeftOuter(clear: ColumnBatch, present: ColumnBatch): Unit

  /** The kernel batches: a null-value build, a present build, and a zero-row probe batch. */
  protected def kernelClear: ColumnBatch
  protected def kernelPresent: ColumnBatch
  protected def kernelEmptyBatch: ColumnBatch

  /** Decoded outer rows of one published batch. */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  protected def decodeRows(batch: ColumnBatch, absent: AbsentSide): Seq[Any]

  /** The suite's exact over-budget message pins for the broadcast and shuffle-hash throws. */
  protected def assertBudgetMessages(
      thrown: IllegalStateException,
      hashedThrow: IllegalStateException,
  ): Unit

  /** The suite's pre-budget pin, when it has one. */
  protected def checkRetainedBuild(): Unit = ()

  /** The suite's sort-merge spill refusal text. */
  protected def sortMergeSpillText: String

  /** The cases' join inputs. */
  protected def presentPairs: DistCollection[(K, V)]
  protected def otherPairs: DistCollection[(K, V)]
  protected def rowPathLeft: DistCollection[(K, V)]
  protected def rowPathRight: DistCollection[(K, V)]
  protected def emptyPairs: DistCollection[(K, V)]
  protected def budgetRight: DistCollection[(K, V)]
  protected def nullValueLeft: DistCollection[(K, V)]
  protected def nullValueRight: DistCollection[(K, V)]
  protected def nullKeyLeft: DistCollection[(K, V)]
  protected def nullKeyRight: DistCollection[(K, V)]

  // --- shared helpers ----------------------------------------------------------------

  protected def ran(plan: Plan[_]): Int =
    ColumnarPlanner.tryRun(plan) match
      case Some(parts) => parts.iterator.map(_.data.size).sum
      case None => fail("columnar path declined")

  protected def same[A](joined: DistCollection[A]): Unit =
    joined.collect().toList should contain theSameElementsAs row(joined.collect().toList)

  protected def outerColumns(plan: Plan[_], label: String): (Vector[ColumnBatch], AbsentSide) =
    val op = ColumnarPlanner.lower(plan).getOrElse(fail(s"expected a $label outer plan"))
    ColumnarInterpreter.interpret(plan, op) match
      case ColumnarInterpreter.Columns.Outer(parts, absent) => (parts, absent)
      case other => fail(s"expected outer columns, got $other")

  protected def outerPlan(
      side: String,
      left: DistCollection[(K, V)],
      right: DistCollection[(K, V)],
      strategy: Option[Plan.JoinStrategy],
  ): Plan[_] =
    side match
      case "left" => TypedJoin.leftOuter(left.plan, right.plan, TypedJoin.hint(strategy))
      case "right" => TypedJoin.rightOuter(left.plan, right.plan, TypedJoin.hint(strategy))
      case "full" => TypedJoin.fullOuter(left.plan, right.plan, TypedJoin.hint(strategy))
      case other => fail(s"unknown side $other")

  private def expectedShape(side: String, strategy: Option[Plan.JoinStrategy]): String =
    val kind = strategy match
      case None | Some(Plan.JoinStrategy.ShuffleHash) => "Hash"
      case Some(Plan.JoinStrategy.Broadcast) => "Broadcast"
      case Some(Plan.JoinStrategy.SortMerge) => "SortMerge"
    val sideNode = side match
      case "left" => "Left"
      case "right" => "Right"
      case "full" => "Full"
      case other => fail(s"unknown outer $other")
    val child =
      if (strategy.contains(Plan.JoinStrategy.Broadcast)) then "Scan" else "Exchange(Scan)"
    s"$shapePrefix$kind${sideNode}Outer($child, $child)"

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Null"))
  private def assertDecoded(side: String, batch: ColumnBatch, absent: AbsentSide): Unit =
    decodeRows(batch, absent).foreach { row =>
      row match
        case (null, (_, None)) if Check.same(side, "left") || Check.same(side, "full") => ()
        case (null, (None, _)) if Check.same(side, "right") || Check.same(side, "full") => ()
        case (null, _) => fail(s"$side matched a null key: $row")
        case _ => ()
    }

  // --- shared cases --------------------------------------------------------------------

  suiteLabel should "lower all nine ops and refuse take" in {
    val strategies = Seq(
      None,
      Some(Plan.JoinStrategy.ShuffleHash),
      Some(Plan.JoinStrategy.Broadcast),
      Some(Plan.JoinStrategy.SortMerge),
    )
    Seq("left", "right", "full").foreach { side =>
      strategies.foreach { strategy =>
        val plan = outerPlan(side, presentPairs, otherPairs, strategy)
        val op = ColumnarPlanner.lower(plan).getOrElse(fail(s"$side $strategy did not lower"))
        op.shape shouldBe expectedShape(side, strategy)
        op.kind shouldBe outerKind
        (Check.same(op.kind, triplesKind)) shouldBe false
        (Check.same(op.kind, PhysicalOp.Kind.Triples)) shouldBe false
        ColumnarPlanner.tryTake(plan, 1).isDefined shouldBe false
      }
    }
  }

  it should "match the row path for each strategy" in {
    val strategies = Seq(
      None,
      Some(Plan.JoinStrategy.ShuffleHash),
      Some(Plan.JoinStrategy.Broadcast),
      Some(Plan.JoinStrategy.SortMerge),
    )
    Seq("left", "right", "full").foreach { side =>
      strategies.foreach { strategy =>
        val plan = outerPlan(side, rowPathLeft, rowPathRight, strategy)
        ran(plan) should be > 0
        same(DistCollection(plan))
        if (strategy.contains(Plan.JoinStrategy.SortMerge)) then
          SortMergeRuns.filesWrittenForTest shouldBe 0L
          SortMergeRuns.lastDirectoryForTest shouldBe ""
          hashSpillFiles() shouldBe 0L
          hashSpillDir() shouldBe ""
      }
    }
  }

  it should "keep an empty side on the columnar path" in {
    val strategies = Seq(
      None,
      Some(Plan.JoinStrategy.Broadcast),
      Some(Plan.JoinStrategy.SortMerge),
    )
    Seq("left", "right", "full").foreach { side =>
      strategies.foreach { strategy =>
        Seq(
          (emptyPairs, presentPairs),
          (presentPairs, emptyPairs),
          (emptyPairs, emptyPairs),
        ).foreach { (left, right) =>
          val plan = outerPlan(side, left, right, strategy)
          ColumnarPlanner.tryRun(plan).isDefined shouldBe true
          same(DistCollection(plan))
        }
      }
    }
  }

  it should "keep a null value on the row path" in {
    Seq("left", "right", "full").foreach { side =>
      val plan = outerPlan(side, nullValueLeft, nullValueRight, None)
      val op = ColumnarPlanner.lower(plan).getOrElse(fail(s"$side did not lower"))
      op.shape shouldBe expectedShape(side, None)
      val thrown = intercept[ColumnarFallback] {
        val _ = ColumnarInterpreter.interpret(plan, op)
      }
      thrown.getMessage shouldBe s"a null value on a $side outer join stays on the row path"
      ColumnarPlanner.tryRun(plan).shouldBeEmpty
      same(DistCollection(plan))
    }
  }

  it should "reject a null value in the kernel with IllegalArgumentException" in {
    val hash = intercept[IllegalArgumentException] {
      kernelHashLeftOuter(kernelClear, kernelPresent)
    }
    val broadcast = intercept[IllegalArgumentException] {
      val _ = kernelBroadcastLeftOuter(Vector(kernelClear), kernelPresent, 1024L * 1024L)
    }
    val sorted = intercept[IllegalArgumentException] {
      kernelSortMergeLeftOuter(kernelClear, kernelPresent)
    }
    hash.getMessage should include("fully present")
    broadcast.getMessage should include("fully present")
    sorted.getMessage should include("fully present")
  }

  it should "keep a null key off partition 0's present keys" in {
    Seq("left", "right", "full").foreach { side =>
      val plan = outerPlan(side, nullKeyLeft, nullKeyRight, None)
      ran(plan) should be > 0
      same(DistCollection(plan))
      val (parts, absent) = outerColumns(plan, joinName)
      parts.length shouldBe 4
      parts.zipWithIndex.foreach { (batch, part) =>
        (0 until batch.length).foreach { row =>
          checkKeyRow(side, batch, row)
          if (keyValid(batch, row)) then
            Math.floorMod(keyHashAt(batch, row), parts.length) shouldBe part
          else part shouldBe 0
        }
        assertDecoded(side, batch, absent)
      }
    }
  }

  it should "throw on an over-budget hash build and write no spill file" in {
    ScarletConf.set(ScarletConf.get.copy(broadcastBuildBudgetBytes = 1L))
    checkRetainedBuild()
    val plan = outerPlan("left", presentPairs, budgetRight, Some(Plan.JoinStrategy.Broadcast))
    val thrown = intercept[IllegalStateException] {
      val _ = ColumnarPlanner.tryRun(plan)
    }
    val hashed = outerPlan("left", presentPairs, budgetRight, Some(Plan.JoinStrategy.ShuffleHash))
    val hashedThrow = intercept[IllegalStateException] {
      val _ = ColumnarPlanner.tryRun(hashed)
    }
    assertBudgetMessages(thrown, hashedThrow)
    hashSpillFiles() shouldBe 0L
    hashSpillDir() shouldBe ""
    SortMergeRuns.filesWrittenForTest shouldBe 0L
    hashSpillFiles() shouldBe 0L
  }

  it should "not open a build table for an empty left probe" in {
    val emptyProbe = kernelBroadcastLeftOuter(Vector.empty[ColumnBatch], kernelPresent, 1L)
    val zeroProbe =
      kernelBroadcastLeftOuter(Vector(kernelEmptyBatch), kernelPresent, 1L)
    emptyProbe shouldBe Vector.empty[ColumnBatch]
    zeroProbe shouldBe Vector.empty[ColumnBatch]
  }

  it should "throw on an over-budget sort-merge and write no spill file" in {
    ScarletConf.set(
      ScarletConf.get.copy(spillEnabled = true, spillBudgetBytes = 1L, columnarBatchSize = 4),
    )
    val plan = outerPlan("left", presentPairs, otherPairs, Some(Plan.JoinStrategy.SortMerge))
    val thrown = intercept[IllegalStateException] {
      val _ = ColumnarPlanner.tryRun(plan)
    }
    thrown.getMessage should include(sortMergeSpillText)
    thrown.getMessage should include("above the budget of 1 bytes")
    SortMergeRuns.filesWrittenForTest shouldBe 0L
    SortMergeRuns.lastDirectoryForTest shouldBe ""
    hashSpillFiles() shouldBe 0L
    hashSpillDir() shouldBe ""
  }