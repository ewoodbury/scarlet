package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.{Dataset, TestDatasetSupport}
import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * A numeric array child is kept without a second run. A boxed null still falls back.
 *
 * The fake this fails re-runs `ofIntPairs` under `mapValues` to string: the oracle counter moves.
 * A silent row collect of the element map publishes no batch. Skipping the counter on a boxed null
 * filter would make [[RowBoundary.mapValues]] return a decode, and the null test still requires
 * [[scala.None]].
 */
class TestBoundaryOracle
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with MixedPairSupport:

  private val saved = EngineConfig.get

  override def beforeEach(): Unit =
    EngineConfig.set(saved.copy(columnarExecution = true))
    ScarletRuntime.get.shuffle.clear()
    RowBoundary.resetChildOracleRunsForTest()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    EngineConfig.set(saved)
    ()

  "an int-pair scan under mapValues to string" should "skip the row child" in {
    val scanned = scanPairs
    val mapped = scanned.mapValues[Int, Int, String]((value: Int) => value.toString)
    PhysicalPlanner.lower(mapped.plan).isDefined shouldBe false
    val sink = new CountingSink
    val found = ColumnMetrics.withSink(sink) {
      ScarletRuntime.get.shuffle.clear()
      mapped.collect().toSeq
    }
    RowBoundary.childOracleRunsForTest shouldBe 0L
    sink.batchCount should be > 0L
    matchesRow(mapped, found)
  }

  "an int scan under flatMap" should "skip the row child" in {
    val mapped = scanInts.flatMap((n: Int) => Seq(n, n + 10))
    PhysicalPlanner.lower(mapped.plan).isDefined shouldBe false
    kept(mapped, 1L)
  }

  "an int-pair scan under flatMapValues" should "skip the row child" in {
    val mapped = scanPairs.flatMapValues((value: Int) => Seq(value, value + 1))
    PhysicalPlanner.lower(mapped.plan).isDefined shouldBe false
    kept(mapped, 1L)
  }

  "an int scan under sortBy" should "skip the row child" in {
    val sorted = unsortedInts.sortBy((n: Int) => n)
    PhysicalPlanner.lower(sorted.plan).isDefined shouldBe false
    kept(sorted, 1L) shouldBe Seq(1, 2, 3, 4)
  }

  "two int-pair scans under cogroup" should "skip both row children" in {
    val left = pairScan
    val right = latePairs
    val grouped = TestDatasetSupport.cogroup(left, right)
    PhysicalPlanner.lower(grouped.plan).isDefined shouldBe false
    kept(grouped, 2L)
  }

  "an int scan under map to long" should "skip the row child and stay unlowered" in {
    val mapped = scanInts.map((value: Int) => value.toLong)
    PhysicalPlanner.lower(mapped.plan).isDefined shouldBe false
    kept(mapped, 1L)
  }

  "an int mapValues to long" should "stay on its kernel and off the boundary" in {
    val mapped = pairScan.mapValues[Int, Int, Long]((value: Int) => value.toLong)
    PhysicalPlanner.lower(mapped.plan) match
      case Some(_: PhysicalOp.IntLongMapValue) => succeed
      case other => fail(s"expected an IntLongMapValue root, got $other")
    val found = mapped.collect().toSeq
    RowBoundary.childOracleRunsForTest shouldBe 0L
    matchesRow(mapped, found)
  }

  "a null key under mapValues to string" should "still compare the child and fall back" in {
    val scanned = nullKey
    val mapped =
      scanned
        .filterKeys((key: Int) => key >= 0)
        .mapValues[Int, Int, String](value => value.toString)
    mapped.plan match
      case Plan.RelOp(
            Rel.Project(_, Vector((Expr.Opaque(f, _, _, _), _)), Some(ColumnPick.Value)),
            Vector(source),
          ) =>
        rowMapValues(source, f).shouldBeEmpty
      case other => fail(s"expected mapValues, got $other")
    RowBoundary.childOracleRunsForTest should be > 0L
    val found = show(mapped.collect().toSeq)
    found shouldBe row(show(mapped.collect().toSeq))
    found.exists(_.contains("null")) shouldBe true
  }

  private def kept[A](data: Dataset[A], batches: Long): Seq[A] =
    val sink = new CountingSink
    val found = ColumnMetrics.withSink(sink) {
      ScarletRuntime.get.shuffle.clear()
      data.collect().toSeq
    }
    RowBoundary.childOracleRunsForTest shouldBe 0L
    sink.batchCount should be >= batches
    matchesRow(data, found)

  /** Columnar rows match the row plan, and that row plan publishes no batch. */
  private def matchesRow[A](data: Dataset[A], found: Seq[A]): Seq[A] =
    val rowSink = new CountingSink
    val again = ColumnMetrics.withSink(rowSink)(row(data.collect().toSeq))
    rowSink.batchCount shouldBe 0L
    found shouldBe again
    found

  /**
   * The row boundary's read of a `mapValues` plan. Plan is invariant, and the rel spec stores the
   * closure as [[scala.AnyRef]], so the source and the closure cross a named erasure boundary:
   * [[RowBoundary.mapValues]] applies the closure to the decoded pairs, as it always has.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def rowMapValues(
      source: Plan[?],
      fn: AnyRef,
  ): Option[Seq[Partition[?]]] =
    RowBoundary
      .mapValues(
        source.asInstanceOf[Plan[(Any, Any)]],
        fn.asInstanceOf[Any => Any],
        QueryContext.compatibility,
      )
