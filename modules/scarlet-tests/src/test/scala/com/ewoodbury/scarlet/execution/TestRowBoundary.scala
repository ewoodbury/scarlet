package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.{Dataset, TestDatasetSupport}
import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * `flatMap` keeps a columnar child when the decoded partitions match the row executor.
 *
 * An int scan publishes a batch, and `collect` equals the row `flatMap`. A checksum with no batch
 * is not this test. A null key or null value on a lowered filter does not match: the filter drops
 * the null, and the row predicate keeps the unboxed null. That `flatMap` is [[scala.None]], and
 * `collect` equals the row plan. Unboxing the null to `0` and calling that a match is not this
 * test. `flatMapValues` uses that same decode. An int-pair scan publishes a batch. A null value on
 * a lowered filter is [[scala.None]]. Untyped `sortBy` publishes the child and matches the row
 * order. A per-partition sort is not this test. `cogroup` publishes each scan. One null mismatch
 * is [[scala.None]] for the whole cogroup. A hash join is not this test. A refused `mapValues` to
 * string publishes the int-pair scan and matches the row map. A same-type `mapValues` still
 * lowers. A null key under that refused map is [[scala.None]]. Unboxing that null to `0` and
 * calling it a match is not this test.
 */
class TestRowBoundary
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with MixedPairSupport:

  private val saved = EngineConfig.get

  override def beforeEach(): Unit =
    EngineConfig.set(saved.copy(columnarExecution = true))
    ScarletRuntime.get.shuffle.clear()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    EngineConfig.set(saved)
    ()

  "an int scan under flatMap" should "publish the scan and match the row flatMap" in {
    val scanned = scanInts
    val mapped = scanned.flatMap((n: Int) => Seq(n, n + 10))
    PhysicalPlanner.lower(mapped.plan, QueryContext.compatibility).isEmpty shouldBe true
    PhysicalPlanner.lower(scanned.plan).isDefined shouldBe true
    mapped.plan match
      case Plan.FlatMapOp(source, f) =>
        RowBoundary.flatMap(source, f, QueryContext.compatibility).isDefined shouldBe true
      case other => fail(s"expected flatMap, got $other")

    val sink = new CountingSink
    val found = ColumnMetrics.withSink(sink) {
      ScarletRuntime.get.shuffle.clear()
      mapped.collect().toSeq
    }
    sink.batchCount should be > 0L
    found shouldBe row(mapped.collect().toSeq)
  }

  "a null key on filterKeys under flatMap" should "stay on the row plan" in {
    val scanned = nullKey
    val mapped = scanned.filterKeys((key: Int) => key >= 0).flatMap(keep)
    refuse(mapped)
    val found = show(collect(mapped))
    found shouldBe row(show(collect(mapped)))
    found.exists(_.contains("null")) shouldBe true
  }

  "a null value on filterValues under flatMap" should "stay on the row plan" in {
    val scanned = nullValue
    val mapped = scanned.filterValues((value: Int) => value >= 0).flatMap(keep)
    refuse(mapped)
    val found = show(collect(mapped))
    found shouldBe row(show(collect(mapped)))
    found.exists(_.contains("null")) shouldBe true
  }

  "an int-pair scan under flatMapValues" should "publish the scan and match the row function" in {
    val scanned = scanPairs
    val mapped = scanned.flatMapValues((value: Int) => Seq(value, value + 1))
    PhysicalPlanner.lower(mapped.plan, QueryContext.compatibility).isEmpty shouldBe true
    PhysicalPlanner.lower(scanned.plan).isDefined shouldBe true
    mapped.plan match
      case Plan.FlatMapValuesOp(source, f) =>
        RowBoundary.flatMapValues(source, f, QueryContext.compatibility).isDefined shouldBe true
      case other => fail(s"expected flatMapValues, got $other")

    val sink = new CountingSink
    val found = ColumnMetrics.withSink(sink) {
      ScarletRuntime.get.shuffle.clear()
      mapped.collect().toSeq
    }
    sink.batchCount should be > 0L
    found shouldBe row(mapped.collect().toSeq)
  }

  "a null value on filterValues under flatMapValues" should "stay on the row plan" in {
    val scanned = nullValue
    val mapped =
      scanned.filterValues((value: Int) => value >= 0).flatMapValues((value: Int) => Seq(value))
    PhysicalPlanner.lower(mapped.plan, QueryContext.compatibility).isEmpty shouldBe true
    mapped.plan match
      case Plan.FlatMapValuesOp(source, f) =>
        RowBoundary.flatMapValues(source, f, QueryContext.compatibility).shouldBeEmpty
      case other => fail(s"expected flatMapValues, got $other")
    collect(mapped) shouldBe row(collect(mapped))
  }

  "an int scan under sortBy" should "publish the scan and match the row order" in {
    val scanned = unsortedInts
    val sorted = scanned.sortBy((n: Int) => n)
    PhysicalPlanner.lower(sorted.plan, QueryContext.compatibility).isEmpty shouldBe true
    PhysicalPlanner.lower(scanned.plan).isDefined shouldBe true
    sorted.plan match
      case Plan.SortByOp(source, keyFunc, ordering) =>
        RowBoundary
          .sortBy(source, keyFunc, ordering, QueryContext.compatibility)
          .isDefined shouldBe true
      case other => fail(s"expected sortBy, got $other")

    val sink = new CountingSink
    val found = ColumnMetrics.withSink(sink) {
      ScarletRuntime.get.shuffle.clear()
      sorted.collect().toSeq
    }
    sink.batchCount should be > 0L
    found shouldBe Seq(1, 2, 3, 4)
    found shouldBe row(sorted.collect().toSeq)
  }

  "a null key on filterKeys under sortBy" should "stay on the row plan" in {
    val scanned = nullKey
    val sorted =
      scanned.filterKeys((key: Int) => key >= 0).sortBy((pair: (Int, Int)) => pair._1)
    PhysicalPlanner.lower(sorted.plan, QueryContext.compatibility).isEmpty shouldBe true
    sorted.plan match
      case Plan.SortByOp(source, keyFunc, ordering) =>
        RowBoundary.sortBy(source, keyFunc, ordering, QueryContext.compatibility).shouldBeEmpty
      case other => fail(s"expected sortBy, got $other")
    val found = show(collect(sorted))
    found shouldBe row(show(collect(sorted)))
    found.exists(_.contains("null")) shouldBe true
  }

  "two int-pair scans under cogroup" should "publish both scans and match the row groups" in {
    val left = pairScan
    val right = latePairs
    val grouped = TestDatasetSupport.cogroup(left, right)
    PhysicalPlanner.lower(grouped.plan, QueryContext.compatibility).isEmpty shouldBe true
    PhysicalPlanner.lower(left.plan).isDefined shouldBe true
    PhysicalPlanner.lower(right.plan).isDefined shouldBe true
    grouped.plan match
      case Plan.CoGroupOp(leftPlan, rightPlan) =>
        RowBoundary
          .cogroup(leftPlan, rightPlan, QueryContext.compatibility)
          .isDefined shouldBe true
      case other => fail(s"expected cogroup, got $other")

    val sink = new CountingSink
    val found = ColumnMetrics.withSink(sink) {
      ScarletRuntime.get.shuffle.clear()
      grouped.collect().toSeq
    }
    sink.batchCount should be >= 2L
    groupValues(found) shouldBe Map(
      1 -> (Seq(10), Seq.empty[Int]),
      2 -> (Seq(20), Seq(30)),
      3 -> (Seq.empty[Int], Seq(40)),
    )
    found shouldBe row(grouped.collect().toSeq)
  }

  "a null key on one cogroup side" should "refuse the whole cogroup" in {
    val left = nullKey.filterKeys((key: Int) => key >= 0)
    val right = DatasetPlans.ofIntPairs(Array(1), Array(40), 1)
    val grouped = TestDatasetSupport.cogroup(left, right)
    PhysicalPlanner.lower(grouped.plan, QueryContext.compatibility).isEmpty shouldBe true
    grouped.plan match
      case Plan.CoGroupOp(leftPlan, rightPlan) =>
        RowBoundary.cogroup(leftPlan, rightPlan, QueryContext.compatibility).shouldBeEmpty
      case other => fail(s"expected cogroup, got $other")
    grouped.collect().toSeq shouldBe row(grouped.collect().toSeq)
  }

  "a scan beside a row map under cogroup" should "publish the scan and match the row groups" in {
    val left = pairScan
    val right =
      DatasetPlans.ofIntPairs(Array(2), Array(7), 1).mapValues((value: Int) => value.toString)
    val grouped = TestDatasetSupport.cogroup(left, right)
    PhysicalPlanner.lower(left.plan).isDefined shouldBe true
    PhysicalPlanner.lower(right.plan).isDefined shouldBe false
    grouped.plan match
      case Plan.CoGroupOp(leftPlan, rightPlan) =>
        RowBoundary
          .cogroup(leftPlan, rightPlan, QueryContext.compatibility)
          .isDefined shouldBe true
      case other => fail(s"expected cogroup, got $other")

    val sink = new CountingSink
    val found = ColumnMetrics.withSink(sink) {
      ScarletRuntime.get.shuffle.clear()
      grouped.collect().toSeq
    }
    sink.batchCount should be > 0L
    groupValues(found) shouldBe Map(
      1 -> (Seq(10), Seq.empty[String]),
      2 -> (Seq(20), Seq("7")),
    )
    found shouldBe row(grouped.collect().toSeq)
  }

  "an int-pair scan under mapValues to string" should "publish the scan and match the row map" in {
    val scanned = scanPairs
    val mapped = scanned.mapValues((value: Int) => value.toString)
    PhysicalPlanner.lower(mapped.plan, QueryContext.compatibility).isEmpty shouldBe true
    PhysicalPlanner.lower(mapped.plan).isDefined shouldBe false
    PhysicalPlanner.lower(scanned.plan).isDefined shouldBe true
    mapped.plan match
      case Plan.RelOp(
            Rel.Project(_, Vector((Expr.Opaque(f, _, _, _), _)), Some(ColumnPick.Value)),
            Vector(source),
          ) =>
        rowMapValues(source, f).isDefined shouldBe true
      case other => fail(s"expected mapValues, got $other")

    val sink = new CountingSink
    val found = ColumnMetrics.withSink(sink) {
      ScarletRuntime.get.shuffle.clear()
      mapped.collect().toSeq
    }
    sink.batchCount should be > 0L
    found shouldBe Seq((1, "10"), (2, "20"), (3, "30"), (4, "40"))
    found shouldBe row(mapped.collect().toSeq)
  }

  "an int scan under map to string" should "publish the scan and match the row map" in {
    val scanned = scanInts
    val mapped = scanned.map((n: Int) => n.toString)
    PhysicalPlanner.lower(mapped.plan, QueryContext.compatibility).isEmpty shouldBe true
    PhysicalPlanner.lower(mapped.plan).isDefined shouldBe false
    PhysicalPlanner.lower(scanned.plan).isDefined shouldBe true
    mapped.plan match
      case Plan.MapOp(source, f) =>
        RowBoundary.map(source, f, QueryContext.compatibility).isDefined shouldBe true
      case other => fail(s"expected map, got $other")

    val sink = new CountingSink
    val found = ColumnMetrics.withSink(sink) {
      ScarletRuntime.get.shuffle.clear()
      mapped.collect().toSeq
    }
    sink.batchCount should be > 0L
    found shouldBe Seq("1", "2", "3", "4")
    found shouldBe row(mapped.collect().toSeq)
  }

  "an int mapValues" should "still lower as MapValue" in {
    val scanned = pairScan
    val mapped = scanned.mapValues((value: Int) => value + 1)
    PhysicalPlanner.lower(mapped.plan) match
      case Some(_: PhysicalOp.MapValue) => succeed
      case other => fail(s"expected a MapValue root, got $other")
  }

  "a null key on filterKeys under mapValues to string" should "stay on the row plan" in {
    val scanned = nullKey
    val mapped =
      scanned.filterKeys((key: Int) => key >= 0).mapValues((value: Int) => value.toString)
    PhysicalPlanner.lower(mapped.plan, QueryContext.compatibility).isEmpty shouldBe true
    mapped.plan match
      case Plan.RelOp(
            Rel.Project(_, Vector((Expr.Opaque(f, _, _, _), _)), Some(ColumnPick.Value)),
            Vector(source),
          ) =>
        rowMapValues(source, f).shouldBeEmpty
      case other => fail(s"expected mapValues, got $other")
    val found = collect(mapped).map(showCell)
    found shouldBe row(collect(mapped).map(showCell))
    found.exists(_.contains("null")) shouldBe true
  }

  private def groupValues[A](
      rows: Seq[(Int, (Iterable[Int], Iterable[A]))],
  ): Map[Int, (Seq[Int], Seq[A])] =
    rows.map { case (key, (leftVals, rightVals)) =>
      key -> (leftVals.toSeq, rightVals.toSeq)
    }.toMap

  private def refuse(mapped: Dataset[(Int, Int)]): Unit =
    PhysicalPlanner.lower(mapped.plan, QueryContext.compatibility).isEmpty shouldBe true
    mapped.plan match
      case Plan.FlatMapOp(source, f) =>
        RowBoundary.flatMap(source, f, QueryContext.compatibility).shouldBeEmpty
      case other => fail(s"expected flatMap, got $other")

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
