package com.ewoodbury.scarlet.execution
import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink}
import com.ewoodbury.scarlet.core.internal.{ColumnPick, Expr, Partition, Plan, Rel}
import com.ewoodbury.scarlet.execution.schema.*
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * Pins the finished foundation contract.
 *
 * The [[PhysicalOp]] class and the stored form name the kernel. A collect that matches the row
 * path is not enough: a kind match can build [[PhysicalOp.IntLongMapValue]] without
 * [[PlanInfo.choose]], and a widened plan can publish no batch. The row collect is a real run with
 * columnar execution off.
 */
class TestFoundationLock extends FoundationPaths:

  "an int-pair mapValues to long" should "choose IntLongMapValue and publish a batch" in {
    val mapped = widened
    PlanInfo.resetChooseCallsForTest()
    val root = lowered(mapped.plan)
    root.shape shouldBe "IntLongMapValue(Scan)"
    root match
      case _: PhysicalOp.IntLongMapValue => succeed
      case other => fail(s"expected IntLongMapValue, got $other")
    KindTable.known(root) match
      case _: Output.IntLongPairs => succeed
      case other => fail(s"expected Output.IntLongPairs, got $other")
    KindTable.known(root) should not be KindTable.AssumedIntLong
    PlanInfo.chooseCallsForTest should be > 0
    val rows = columnar {
      ColumnMetrics.withSink(new CountingSink) {
        val collected = mapped.collect().toSeq
        ColumnMetrics.batchCount should be > 0L
        collected
      }
    }
    rows shouldBe row(mapped.collect().toSeq)
  }

  "reduceByKey of that widened map" should "choose IntLongProjectSum and publish a batch" in {
    val reduced =
      widened.reduceByKey[Int, Long]((left: Long, right: Long) => left + right)
    val root = lowered(reduced.plan)
    root.shape shouldBe "HashAggregate(Exchange(IntLongMapValue(Scan)))"
    root match
      case PhysicalOp.Agg(
            PhysicalOp.Exchange(_: PhysicalOp.IntLongMapValue),
            AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntLongSum),
            _,
          ) =>
        succeed
      case other => fail(s"expected an int-long sum aggregate, got $other")
    val rows = columnar {
      ColumnMetrics.withSink(new CountingSink) {
        val collected = reduced.collect().toSeq
        ColumnMetrics.batchCount should be > 0L
        collected
      }
    }
    rows shouldBe row(reduced.collect().toSeq)
  }

  "an int-pair mapValues that stays int" should "choose MapValue and ask the binder" in {
    val mapped = intPairs.mapValues((value: Int) => value + 1)
    PlanInfo.resetChooseCallsForTest()
    val root = lowered(mapped.plan)
    root match
      case _: PhysicalOp.MapValue => succeed
      case other => fail(s"expected MapValue, got $other")
    PlanInfo.chooseCallsForTest should be > 0
  }

  "a long-pair mapValues" should "choose MapValue and not build IntLongMapValue" in {
    val mapped = DatasetPlans
      .ofLongPairs(Array(1L, 2L, 3L, 4L), Array(10L, 20L, 30L, 40L), 2)
      .mapValues((value: Long) => value + 1L)
    val root = lowered(mapped.plan)
    root match
      case _: PhysicalOp.IntLongMapValue => fail("long mapValues lowered as IntLongMapValue")
      case _: PhysicalOp.MapValue => succeed
      case other => fail(s"expected MapValue, got $other")
  }

  "an int-pair mapValues to string" should "keep the row boundary and publish a batch" in {
    val mapped = intPairs.mapValues((value: Int) => value.toString)
    PhysicalPlanner.lower(mapped.plan).shouldBeEmpty
    mapped.plan match
      case Plan.RelOp(
            Rel.Project(_, Vector((Expr.Opaque(f, _, _, _), _)), Some(ColumnPick.Value)),
            Vector(source),
            _,
          ) =>
        rowMapValues(source, f).isDefined shouldBe true
      case other => fail(s"expected mapValues, got $other")
    val rows = columnar {
      ColumnMetrics.withSink(new CountingSink) {
        val collected = mapped.collect().toSeq
        ColumnMetrics.batchCount should be > 0L
        collected
      }
    }
    rows shouldBe row(mapped.collect().toSeq)
  }

  "an element map from int to long" should "stay empty and not ask the binder" in {
    val mapped = DatasetPlans.ofInts(Array(1, 2, 3, 4), 2).map((value: Int) => value.toLong)
    PlanInfo.resetChooseCallsForTest()
    PhysicalPlanner.lower(mapped.plan).shouldBeEmpty
    PlanInfo.chooseCallsForTest shouldBe 0
  }

  "a filter above the widened map" should "lower a value filter and a row filter" in {
    val byValue = widened.filterValues((value: Long) => value > 0L)
    val byRow = widened.filter((pair: (Int, Long)) => pair._2 > 0L)
    PhysicalPlanner.lower(byValue.plan).map(_.shape) shouldBe Some(
      "FilterValue(IntLongMapValue(Scan))",
    )
    PhysicalPlanner.lower(byRow.plan).map(_.shape) shouldBe Some(
      "FilterRow(IntLongMapValue(Scan))",
    )
  }

  "countByKey of the widened map" should "count the int keys" in {
    PhysicalPlanner.lower(widened.countByKey.plan).map(_.shape) shouldBe Some(
      "CountByKey(Exchange(IntLongMapValue(Scan)))",
    )
  }

  "reduceByKey that keeps the left long" should "lower the int-long hash aggregate" in {
    val kept = widened.reduceByKey[Int, Long]((left: Long, _: Long) => left)
    PhysicalPlanner.lower(kept.plan).map(_.shape) shouldBe Some(
      "IntLongHashAggregate(Exchange(IntLongMapValue(Scan)))",
    )
  }

  "an int scan under flatMap" should "keep the row boundary and publish a batch" in {
    val scanned = DatasetPlans.ofInts(Array(1, 2, 3, 4), 2)
    val mapped = scanned.flatMap((n: Int) => Seq(n, n + 10))
    mapped.plan match
      case Plan.FlatMapOp(source, f) =>
        RowBoundary.flatMap(source, f, QueryContext.compatibility).isDefined shouldBe true
      case other => fail(s"expected flatMap, got $other")
    val rows = columnar {
      ColumnMetrics.withSink(new CountingSink) {
        val collected = mapped.collect().toSeq
        ColumnMetrics.batchCount should be > 0L
        collected
      }
    }
    rows shouldBe row(mapped.collect().toSeq)
  }

  "IntLongMapBinding on a mapped triple project" should "ask and return none" in {
    val triples = PhysicalOp.Scan(PhysicalOp.Kind.Triples, Seq.empty)
    val child = PhysicalOp.MapKey(PhysicalOp.Project(triples, (row: Int) => row), identity[Int])
    child.kind shouldBe PhysicalOp.Kind.Pairs
    KindTable.known(child) shouldBe KindTable.AssumedIntLong
    PlanInfo.resetChooseCallsForTest()
    PlanNarrow.intLongMapValue(child, (v: Int) => v.toLong).shouldBeEmpty
    PlanInfo.chooseCallsForTest should be > 0
  }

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
