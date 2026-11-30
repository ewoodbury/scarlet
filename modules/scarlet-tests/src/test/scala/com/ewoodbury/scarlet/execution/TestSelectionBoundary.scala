package com.ewoodbury.scarlet.execution
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{DistCollection, IntJoinTriplePredicate}
import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.{Plan, ScarletConf}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * Plan-level proof of where a stack of unfused filters compacts. Counts are
 * [[ColumnMetrics.batchCount]], not wall time. Collect and take of a two-filter int-pair or
 * int-triple stack decode the survivor index and do not publish the compact. Interpreting that
 * stack still compacts. A single-column chain publishes one batch per filter. One pair slot filter
 * decodes a survivor index. Its interpret still chains the existing kernel.
 */
class TestSelectionBoundary extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get

  override def afterEach(): Unit =
    ColumnMetrics.restore(NoOpSink)
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(original)
    ()

  "a boolean stack" should "publish one batch per filter and call the second predicate on every survivor" in {
    val rows = Seq(true, false, true)
    val firstCalls = new AtomicInteger
    val secondCalls = new AtomicInteger
    val stacked = DistCollection(rows, 1)
      .filter { (value: Boolean) =>
        firstCalls.incrementAndGet()
        value || !value
      }
      .filter { (value: Boolean) =>
        secondCalls.incrementAndGet()
        value
      }

    shape(stacked.plan) shouldBe "Filter(Filter(Scan))"
    val expected = row(stacked.collect())
    // `row` runs both predicates. The counters start again for the columnar pass.
    firstCalls.set(0)
    secondCalls.set(0)
    val (collected, batches, visits, _) = footprint(stacked.collect())
    collected shouldBe expected
    collected shouldBe Seq(true, true)
    // Encode, then one kernel publish per filter.
    batches shouldBe 3L
    visits shouldBe 2L
    firstCalls.get() shouldBe 3
    secondCalls.get() shouldBe 3
  }

  it should "publish one batch for each of three filters" in {
    val stacked = DistCollection(Seq(true, false, true, false), 1)
      .filter((value: Boolean) => value || !value)
      .filter((value: Boolean) => value || !value)
      .filter((value: Boolean) => value)

    shape(stacked.plan) shouldBe "Filter(Filter(Filter(Scan)))"
    val expected = row(stacked.collect())
    val (collected, batches, visits, _) = footprint(stacked.collect())
    collected shouldBe expected
    collected shouldBe Seq(true, true)
    batches shouldBe 4L
    visits shouldBe 3L
  }

  "dictionary literals" should "publish one batch per equals filter and count without that chain" in {
    val source = DistCollection(Seq("US", "CA", "US", "GB"), 1)
    val stacked = source.filterStringEquals("US").filterStringEquals("US")

    shape(stacked.plan) shouldBe "Filter(Filter(Scan))"
    val expected = row(stacked.collect())
    val (collected, batches, visits, _) = footprint(stacked.collect())
    collected shouldBe expected
    // Encode, then one kernel publish per filter.
    batches shouldBe 3L
    visits shouldBe 2L

    val (counted, countBatches, _, _) = footprint(stacked.count())
    counted shouldBe 2L
    countBatches shouldBe 1L
  }

  it should "run a general predicate on an empty cell and then a dictionary literal" in {
    val source = DistCollection(stringsWithNull(), 1)
    val calls = new AtomicInteger
    val sawAbsent = new AtomicInteger
    val stacked = source
      .filter { (value: String) =>
        calls.incrementAndGet()
        if (BatchCodec.isAbsent(value)) then sawAbsent.incrementAndGet()
        BatchCodec.isAbsent(value) || isUs(value)
      }
      .filterStringEquals("US")

    shape(stacked.plan) shouldBe "Filter(Filter(Scan))"
    val expected = row(stacked.collect())
    // `row` runs the general predicate. The counters start again for the columnar pass.
    calls.set(0)
    sawAbsent.set(0)
    val (collected, batches, visits, _) = footprint(stacked.collect())
    collected shouldBe expected
    collected shouldBe Seq("US", "US")
    batches shouldBe 3L
    visits shouldBe 2L
    calls.get() shouldBe stringsWithNull().length
    sawAbsent.get() shouldBe 1
  }

  it should "not call a later general predicate on rows a dictionary literal dropped" in {
    val calls = new AtomicInteger
    val sawAbsent = new AtomicInteger
    val stacked = DistCollection(stringsWithNull(), 1)
      .filterStringEquals("US")
      .filter { (value: String) =>
        calls.incrementAndGet()
        if (BatchCodec.isAbsent(value)) then sawAbsent.incrementAndGet()
        !BatchCodec.isAbsent(value)
      }

    shape(stacked.plan) shouldBe "Filter(Filter(Scan))"
    val expected = row(stacked.collect())
    // `row` runs the general predicate. The counters start again for the columnar pass.
    calls.set(0)
    sawAbsent.set(0)
    val (collected, batches, visits, _) = footprint(stacked.collect())
    collected shouldBe expected
    collected shouldBe Seq("US", "US")
    batches shouldBe 3L
    visits shouldBe 2L
    calls.get() shouldBe 2
    sawAbsent.get() shouldBe 0
  }

  it should "keep two general filters on the pipeline and publish a hand-built chain twice" in {
    val source = DistCollection(stringsWithNull(), 1)
    val logical = Plan.FilterOp(
      Plan.FilterOp(source.plan, keepsAbsentOrUs),
      keepsAbsentOrUs,
    )
    shape(logical) shouldBe "Pipeline2(Scan)"

    val scan = ColumnarPlanner.lower(source.plan).getOrElse(fail("expected a string scan"))
    val op = PhysicalOp.Filter(
      PhysicalOp.Filter(scan, PhysicalOp.Slot.Element),
      PhysicalOp.Slot.Element,
    )
    arm()
    val (decoded, batches, visits, _) = footprint {
      val columns = ColumnarInterpreter.interpret(logical, op)
      BatchCodec.decodeNullableStrings(onlyBatch(columns))
    }
    decoded shouldBe Seq(Some("US"), None, Some("US"))
    // Encode, then one kernel publish per hand-built filter.
    batches shouldBe 3L
    visits shouldBe 2L

    val utf8 = footprint {
      val columns = ColumnarInterpreter.interpret(logical, op)
      onlyBatch(columns).columns.lift(0).getOrElse(fail("expected a column"))
    }._1 match
      case column: DictUtf8Column => column
      case other => fail(s"expected Utf8Dict, got $other")
    utf8.isValid(1) shouldBe false
    utf8.codes(1) shouldBe 0

    val piped = source.filter(keepsAbsentOrUs).filter(keepsAbsentOrUs)
    row(piped.collect()) shouldBe footprint(piped.collect())._1
  }

  "pair filters" should "decode FilterValue(FilterKey) without publishing the compact" in {
    val firstCalls = new AtomicInteger
    val secondCalls = new AtomicInteger
    val stacked = DistCollection(Seq((1, 2), (3, 4), (5, 0), (0, 7)), 1)
      .filterKeys { (key: Int) =>
        firstCalls.incrementAndGet()
        key % 2 == 1
      }
      .filterValues { (value: Int) =>
        secondCalls.incrementAndGet()
        value >= 0
      }

    shape(stacked.plan) shouldBe "FilterValue(FilterKey(Scan))"
    val expected = row(stacked.collect())
    // `row` runs both predicates. The counters start again for the columnar pass.
    firstCalls.set(0)
    secondCalls.set(0)
    val (collected, batches, visits, _) = footprint(stacked.collect())
    collected shouldBe Seq((1, 2), (3, 4), (5, 0))
    collected shouldBe expected
    // Encode only. The survivor index is decoded in place, so the compact is not published.
    batches shouldBe 1L
    visits shouldBe 1L
    firstCalls.get() shouldBe 4
    secondCalls.get() shouldBe 3
  }

  it should "decode two FilterKey nodes without publishing the compact" in {
    val stacked = DistCollection(Seq((1, 2), (3, 4), (4, 8), (0, 3)), 1)
      .filterKeys((key: Int) => key != 4)
      .filterKeys((key: Int) => key >= 0)

    shape(stacked.plan) shouldBe "FilterKey(FilterKey(Scan))"
    val (collected, batches, visits, _) = footprint(stacked.collect())
    collected shouldBe Seq((1, 2), (3, 4), (0, 3))
    // Encode only. The survivor index is decoded in place, so the compact is not published.
    batches shouldBe 1L
    visits shouldBe 1L
  }

  it should "decode FilterRow(FilterKey) without publishing the compact" in {
    val stacked = DistCollection(Seq((1, 5), (4, 1), (0, 3)), 1)
      .filterKeys((key: Int) => key > 0)
      .filter { case (key, value) => key < value }

    shape(stacked.plan) shouldBe "FilterRow(FilterKey(Scan))"
    val (collected, batches, visits, _) = footprint(stacked.collect())
    collected shouldBe Seq((1, 5))
    // Encode only. The survivor index is decoded in place, so the compact is not published.
    batches shouldBe 1L
    visits shouldBe 1L
  }

  it should "keep a null payload beside FilterKey and skip a null predicate column" in {
    val rows = nullPairs()
    val firstCalls = new AtomicInteger
    val secondCalls = new AtomicInteger
    val source = DistCollection(rows, 1)
    val stacked = source
      .filterKeys { (key: Int) =>
        firstCalls.incrementAndGet()
        key != 4
      }
      .filterKeys { (key: Int) =>
        secondCalls.incrementAndGet()
        key >= 0
      }
    shape(stacked.plan) shouldBe "FilterKey(FilterKey(Scan))"

    arm()
    val op = ColumnarPlanner.lower(stacked.plan).getOrElse(fail("expected a pair plan"))
    val (decoded, batches, visits, _) = footprint {
      val columns =
        ColumnarInterpreter.interpret(stacked.plan, op, preserveAbsence = true)
      BatchCodec.decodeNullableIntPairs(onlyBatch(columns))
    }
    decoded shouldBe Seq((Some(1), None), (Some(0), Some(3)))
    batches shouldBe 2L
    visits shouldBe 1L
    firstCalls.get() shouldBe 3
    secondCalls.get() shouldBe 2

    val valueCalls = new AtomicInteger
    val valued = source
      .filterKeys((key: Int) => key >= 0)
      .filterValues { (value: Int) =>
        valueCalls.incrementAndGet()
        if (value == 0) then fail("value predicate saw a null payload")
        value > 0
      }
    shape(valued.plan) shouldBe "FilterValue(FilterKey(Scan))"
    val valueOp = ColumnarPlanner.lower(valued.plan).getOrElse(fail("expected a pair plan"))
    val (valueRows, valueBatches, _, _) = footprint {
      val columns =
        ColumnarInterpreter.interpret(valued.plan, valueOp, preserveAbsence = true)
      BatchCodec.decodeNullableIntPairs(onlyBatch(columns))
    }
    valueRows shouldBe Seq((Some(4), Some(8)), (Some(0), Some(3)))
    valueBatches shouldBe 2L
    valueCalls.get() shouldBe 2

    val rowCalls = new AtomicInteger
    val rowed = source
      .filterKeys((key: Int) => key >= 0)
      .filter { case (key, value) =>
        rowCalls.incrementAndGet()
        if (value == 0) then fail("row predicate saw a null payload")
        key < 10
      }
    shape(rowed.plan) shouldBe "FilterRow(FilterKey(Scan))"
    val rowOp = ColumnarPlanner.lower(rowed.plan).getOrElse(fail("expected a pair plan"))
    footprint {
      val columns = ColumnarInterpreter.interpret(rowed.plan, rowOp, preserveAbsence = true)
      BatchCodec.decodeNullableIntPairs(onlyBatch(columns))
    }._1 shouldBe Seq((Some(4), Some(8)), (Some(0), Some(3)))
    rowCalls.get() shouldBe 2
  }

  "triple filters" should "decode two column filters without publishing the compact" in {
    val build = DistCollection.ofIntPairs(Array(1, 2, 3, 4), Array(10, 20, 30, 40), 1)
    val probe = DistCollection.ofIntPairs(Array(1, 2, 4), Array(7, 8, 9), 1)
    val stacked = build.shuffleHashJoin(probe).filterJoinKey(_ % 2 == 0).filterJoinLeft(_ >= 20)
    val joined = build.shuffleHashJoin(probe)

    shape(stacked.plan) shouldBe
      "FilterTripleLeftValue(FilterTripleKey(HashJoin(Exchange(Scan), Exchange(Scan))))"
    onePartition()
    val expected = rowUnder(stacked.collect().toList)
    onePartition()
    val (joinedBatches, joinedVisits) = ColumnMetrics.withSink(new CountingSink) {
      val _ = joined.collect()
      (ColumnMetrics.batchCount, ColumnMetrics.visitCount)
    }
    onePartition()
    val (collected, batches, visits) = ColumnMetrics.withSink(new CountingSink) {
      val value = stacked.collect().toList
      (value, ColumnMetrics.batchCount, ColumnMetrics.visitCount)
    }
    collected shouldBe expected
    // One shuffle partition. The join publishes before the filter. Collect decodes the survivor
    // index and does not publish the compact. The selection still visits that morsel.
    joinedBatches shouldBe 3L
    joinedVisits shouldBe 3L
    batches shouldBe joinedBatches
    visits shouldBe joinedVisits + 1L

    onePartition()
    stacked.take(0) shouldBe empty
    onePartition()
    stacked.take(1) shouldBe rowUnder(stacked.take(1))
    onePartition()
    val rest = stacked.take(10)
    rest shouldBe rowUnder(stacked.take(10))
    rest.length should be > 1
  }

  "collect and take" should "decode a two-filter int-pair stack and skip the compact" in {
    val source = DistCollection.ofIntPairs(Array(1, 2, 3, 4), Array(10, 20, 30, 40), 2)
    val keyCalls = new AtomicInteger
    val valueCalls = new AtomicInteger
    val stacked = source
      .filterKeys { (key: Int) =>
        keyCalls.incrementAndGet()
        key > 1
      }
      .filterValues { (value: Int) =>
        valueCalls.incrementAndGet()
        value < 40
      }
    val expected = row(stacked.collect().toList)
    keyCalls.set(0)
    valueCalls.set(0)

    val (collected, batches, _, decoded) = footprint(stacked.collect().toList)
    collected shouldBe expected
    collected shouldBe List((2, 20), (3, 30))
    decoded shouldBe 2L
    // One pass over both partitions. A second interpret would double the counts.
    keyCalls.get() shouldBe 4
    valueCalls.get() shouldBe 3

    val encode = published {
      val scan = ColumnarPlanner.lower(source.plan).getOrElse(fail("expected a pair scan"))
      val _ = ColumnarInterpreter.interpret(source.plan, scan)
    }
    val compacting = published {
      val op = ColumnarPlanner.lower(stacked.plan).getOrElse(fail("expected a pair filter"))
      val _ = ColumnarInterpreter.interpret(stacked.plan, op)
    }
    val compactPublishes = compacting - encode
    compactPublishes should be > 0L
    (compacting - batches) shouldBe compactPublishes

    keyCalls.set(0)
    valueCalls.set(0)
    val (prefix, prefixBatches, _, prefixDecoded) = footprint(stacked.take(1))
    // Partition 0 holds (1, 10) and (2, 20). One survivor is enough, so partition 1 stays unread.
    prefix shouldBe List((2, 20))
    prefixDecoded shouldBe 1L
    prefixBatches shouldBe 1L
    keyCalls.get() shouldBe 2
    valueCalls.get() shouldBe 1
    prefix shouldBe row(stacked.take(1))

    val (rest, restBatches, _, restDecoded) = footprint(stacked.take(10))
    rest shouldBe expected
    restDecoded shouldBe 2L
    restBatches shouldBe encode

    keyCalls.set(0)
    val (zero, zeroBatches, _, zeroDecoded) = footprint(stacked.take(0))
    zero shouldBe empty
    zeroBatches shouldBe 0L
    zeroDecoded shouldBe 0L
    keyCalls.get() shouldBe 0

    val rejected = source.filterKeys((_: Int) => false).filterValues((_: Int) => true)
    val (dropped, droppedBatches, _, droppedDecoded) = footprint(rejected.collect().toList)
    dropped shouldBe empty
    droppedDecoded shouldBe 0L
    droppedBatches shouldBe encode
    dropped shouldBe row(rejected.collect().toList)
    val (droppedTake, droppedTakeBatches, _, droppedTakeDecoded) = footprint(rejected.take(1))
    droppedTake shouldBe empty
    droppedTakeDecoded shouldBe 0L
    droppedTakeBatches shouldBe encode
    val rejectedCompact = published {
      val op = ColumnarPlanner.lower(rejected.plan).getOrElse(fail("expected a pair filter"))
      val _ = ColumnarInterpreter.interpret(rejected.plan, op)
    }
    (rejectedCompact - droppedBatches) shouldBe (rejectedCompact - encode)

    val single = source.filterKeys((key: Int) => key > 1)
    val singleBatches = footprint(single.collect().toList)._2
    val singleInterpret = published {
      val op = ColumnarPlanner.lower(single.plan).getOrElse(fail("expected a pair filter"))
      val _ = ColumnarInterpreter.interpret(single.plan, op)
    }
    val singleCompact = singleInterpret - encode
    singleCompact should be > 0L
    (singleInterpret - singleBatches) shouldBe singleCompact
    single.collect().toList shouldBe row(single.collect().toList)
    val (singlePrefix, singlePrefixBatches, _, singleDecoded) = footprint(single.take(1))
    singlePrefix shouldBe List((2, 20))
    singleDecoded shouldBe 1L
    // Selection decodes the first partition and does not publish the kernel.
    singlePrefixBatches shouldBe 1L

    // A bare scan collect returns its partitions and does not enter the planner. `keys` does.
    val projected = source.keys
    val projectedBatches = footprint(projected.collect().toList)._2
    val projectedInterpret = published {
      val op = ColumnarPlanner.lower(projected.plan).getOrElse(fail("expected keys"))
      val _ = ColumnarInterpreter.interpret(projected.plan, op)
    }
    projectedBatches shouldBe projectedInterpret
    val projectedOnce = published {
      val op = ColumnarPlanner.lower(projected.plan).getOrElse(fail("expected keys"))
      val _ = ColumnarInterpreter.interpret(projected.plan, op, Some(0))
    }
    val (projectedPrefix, projectedPrefixBatches, _, projectedDecoded) =
      footprint(projected.take(1))
    projectedPrefix shouldBe List(1)
    projectedDecoded shouldBe 1L
    projectedPrefixBatches shouldBe projectedOnce

    val (scanPrefix, scanPrefixBatches, _, scanDecoded) = footprint(source.take(1))
    val scanOnce = published {
      val scan = ColumnarPlanner.lower(source.plan).getOrElse(fail("expected a pair scan"))
      val _ = ColumnarInterpreter.interpret(source.plan, scan, Some(0))
    }
    scanPrefix shouldBe List((1, 10))
    scanDecoded shouldBe 1L
    scanPrefixBatches shouldBe scanOnce
  }

  it should "decode a two-filter int-triple stack on collect and match take to the row path" in {
    val build = DistCollection.ofIntPairs(Array(1, 2, 3, 4), Array(10, 20, 30, 40), 1)
    val probe = DistCollection.ofIntPairs(Array(1, 2, 4), Array(7, 8, 9), 1)
    val joined = build.join(probe)
    val stacked = joined.filterJoinKey(_ % 2 == 0).filterJoinLeft(_ >= 20)
    val rejected = joined.filterJoinKey(_ < 0).filterJoinLeft(_ >= 0)

    onePartition()
    val expected = rowUnder(stacked.collect().toList)
    onePartition()
    val (joinedBatches, _) = ColumnMetrics.withSink(new CountingSink) {
      val _ = joined.collect()
      (ColumnMetrics.batchCount, ColumnMetrics.visitCount)
    }
    onePartition()
    val (collected, batches, _, decoded) = footprintKeeping {
      stacked.collect().toList
    }
    collected shouldBe expected
    decoded shouldBe expected.length.toLong
    batches shouldBe joinedBatches
    onePartition()
    val compacting = ColumnMetrics.withSink(new CountingSink) {
      val op = ColumnarPlanner.lower(stacked.plan).getOrElse(fail("expected a triple filter"))
      val _ = ColumnarInterpreter.interpret(stacked.plan, op)
      ColumnMetrics.batchCount
    }
    val compactPublishes = compacting - joinedBatches
    compactPublishes should be > 0L
    (compacting - batches) shouldBe compactPublishes

    onePartition()
    stacked.take(0) shouldBe empty
    onePartition()
    stacked.take(1) shouldBe rowUnder(stacked.take(1))
    onePartition()
    val rest = stacked.take(expected.length + 5)
    rest shouldBe rowUnder(stacked.take(expected.length + 5))
    rest shouldBe expected

    onePartition()
    val (dropped, droppedBatches, _, droppedDecoded) = footprintKeeping {
      rejected.collect().toList
    }
    dropped shouldBe empty
    droppedDecoded shouldBe 0L
    droppedBatches shouldBe joinedBatches
    dropped shouldBe rowUnder(rejected.collect().toList)
  }

  "take" should "decode only the requested prefix of a filter stack" in {
    val stacked = DistCollection(stringsWithNull(), 1)
      .filter((value: String) => BatchCodec.isAbsent(value) || value.nonEmpty)
      .filterStringEquals("US")

    shape(stacked.plan) shouldBe "Filter(Filter(Scan))"
    val expectedPrefix = row(stacked.take(1))
    val expectedRest = row(stacked.take(10))
    val (prefix, batches, _, decoded) = footprint(stacked.take(1))
    prefix shouldBe expectedPrefix
    prefix shouldBe Seq("US")
    decoded shouldBe 1L
    batches shouldBe 3L

    val (rest, restBatches, _, restDecoded) = footprint(stacked.take(10))
    rest shouldBe expectedRest
    rest shouldBe Seq("US", "US")
    restDecoded shouldBe 2L
    restBatches shouldBe 3L
  }

  "an int stack" should "publish one batch per hand-built filter" in {
    val source = DistCollection(Seq(1, 0, -1, 2), 1)
    val logical = Plan.FilterOp(
      Plan.FilterOp(source.plan, (value: Int) => value >= 0),
      (value: Int) => value != 0,
    )
    arm()
    val scan = ColumnarPlanner.lower(source.plan).getOrElse(fail("expected an int scan"))
    val op = PhysicalOp.Filter(
      PhysicalOp.Filter(scan, PhysicalOp.Slot.Element),
      PhysicalOp.Slot.Element,
    )
    val (collected, batches, visits, _) = footprint {
      ColumnarPlanner
        .runLowered(logical, op, QueryContext.compatibility)
        .getOrElse(fail("hand-built stack did not run"))
        .flatMap(_.data)
    }
    collected shouldBe Seq(1, 2)
    collected shouldBe row(source.filter((value: Int) => value >= 0).filter(_ != 0).collect())
    // Encode, then one kernel publish per filter. An int column is four bytes plus a validity
    // bit, the width next to the survivor index, and the chain still publishes once per filter.
    batches shouldBe 3L
    visits shouldBe 2L
  }

  it should "call the first predicate zero times when the second predicate is ill-typed" in {
    val calls = new AtomicInteger
    val source = DistCollection(Seq(1, 2, 3), 1)
    val logical = Plan.FilterOp(
      Plan.FilterOp(
        source.plan,
        (value: Int) => {
          calls.incrementAndGet()
          value > 0
        },
      ),
      illTypedInt((value: Long) => value > 0L),
    )
    arm()
    val scan = ColumnarPlanner.lower(source.plan).getOrElse(fail("expected an int scan"))
    val op = PhysicalOp.Filter(
      PhysicalOp.Filter(scan, PhysicalOp.Slot.Element),
      PhysicalOp.Slot.Element,
    )
    ColumnarPlanner.runLowered(logical, op, QueryContext.compatibility).shouldBeEmpty
    calls.get() shouldBe 0
  }

  "long filters" should "stay one publish per step, including a hand-built chain" in {
    val source = DistCollection.ofLongs(Array(0L, 1L, -1L, 0L), 1)
    val piped = source.filter((value: Long) => value >= 0L).filter((value: Long) => value == 0L)
    shape(piped.plan) shouldBe "Pipeline2(Scan)"
    val expected = row(piped.collect())
    val (pipedRows, pipelineBatches, pipelineVisits, _) = footprint(piped.collect())
    pipedRows shouldBe expected
    pipelineBatches shouldBe 3L
    pipelineVisits shouldBe 1L

    val firstCalls = new AtomicInteger
    val secondCalls = new AtomicInteger
    val logical = Plan.FilterOp(
      Plan.FilterOp(
        source.plan,
        (value: Long) => {
          firstCalls.incrementAndGet()
          value >= 0L
        },
      ),
      (value: Long) => {
        secondCalls.incrementAndGet()
        value == 0L
      },
    )
    val scan = ColumnarPlanner.lower(source.plan).getOrElse(fail("expected a long scan"))
    val op = PhysicalOp.Filter(
      PhysicalOp.Filter(scan, PhysicalOp.Slot.Element),
      PhysicalOp.Slot.Element,
    )
    arm()
    val (collected, batches, visits, _) = footprint {
      ColumnarPlanner
        .runLowered(logical, op, QueryContext.compatibility)
        .getOrElse(fail("hand-built stack did not run"))
        .flatMap(_.data)
    }
    collected shouldBe Seq(0L, 0L)
    collected shouldBe row(source.filter((value: Long) => value >= 0L).filter(_ == 0L).collect())
    // Encode, then one kernel publish per hand-built filter. Same count as the pipeline.
    batches shouldBe 3L
    visits shouldBe 2L
    firstCalls.get() shouldBe 4
    secondCalls.get() shouldBe 3
  }

  it should "agree with the row path when morsels run in parallel" in {
    val values = (0 until 200).map(row => row % 3 == 0)
    val stacked = DistCollection(values, 1)
      .filter((value: Boolean) => value || !value)
      .filter((value: Boolean) => value)
    val expected = row(stacked.collect())
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(
      original.copy(columnarExecution = true, columnarBatchSize = 8, threadPoolSize = 4),
    )
    stacked.collect() shouldBe expected
  }

  it should "run a long-pair filter stack and match the row path" in {
    val calls = new AtomicInteger
    val source = DistCollection.ofLongPairs(Array(1L, -2L, 0L), Array(4L, 5L, 6L), 1)
    val keep = (pair: (Long, Long)) => {
      calls.incrementAndGet()
      pair._1 >= 0L && pair._2 > 0L
    }
    val stacked = source.filter(keep).filter(keep)
    arm()
    val lowered = ColumnarPlanner
      .lower(stacked.plan)
      .getOrElse(fail("long-pair filter stack stayed on the row path"))
    lowered.shape shouldBe "FilterRow(FilterRow(Scan))"
    // compile casts the predicate and does not call it.
    PredicatePlan.compile(stacked.plan, lowered)
    calls.get() shouldBe 0
    val ran = ColumnarPlanner.tryRun(stacked.plan).getOrElse(fail("stack did not run"))
    // First filter sees three present rows and keeps (1, 4) and (0, 6). The second sees those two.
    calls.get() shouldBe 5
    ran.flatMap(_.data).toList shouldBe List((1L, 4L), (0L, 6L))
    val rowCalls = new AtomicInteger
    val rowKeep = (pair: (Long, Long)) => {
      rowCalls.incrementAndGet()
      pair._1 >= 0L && pair._2 > 0L
    }
    val rowStacked = source.filter(rowKeep).filter(rowKeep)
    ran.flatMap(_.data).toList shouldBe row(rowStacked.collect().toList)
    rowCalls.get() shouldBe 5
  }

  it should "name a type-changing pair map and keep a same-type map fused" in {
    arm()
    val source = DistCollection(Seq(1 -> 4, 2 -> 5), 1)
    val stayed = source.map { case (key, value) => (key + 1, value) }
    ColumnarPlanner.lower(stayed.plan).map(_.shape) shouldBe Some("Project(Scan)")
    ColumnarPlanner.tryGroupedSum(stayed.plan) shouldBe Some(9L)

    val widened = source.map { case (key, value) => (key.toLong, value) }
    ColumnarPlanner.lower(widened.plan).map(_.shape) shouldBe Some("Project(Scan)")
    ColumnarPlanner.tryRun(widened.plan).shouldBeEmpty
    ColumnarPlanner.tryGroupedSum(widened.plan).shouldBeEmpty
    val batch = BatchCodec.intPairs(Seq((1, 4), (2, 5)))
    val (_, steps) = ColumnarPlanner.peelPairOps(widened.plan)
    val thrown = intercept[ColumnarFallback] {
      HashAggregate.sumInt32(batch, 0, 1, steps.toVector)
    }
    thrown.getClass shouldBe classOf[ColumnarFallback]
  }

  it should "fail an outer-batch filter without falling back" in {
    arm()
    val joined = DistCollection(Seq(1 -> 10, 2 -> 20), 1).leftOuterJoin(
      DistCollection(Seq(1 -> 100), 1),
    )
    val predicate = new IntJoinTriplePredicate[(Int, (Int, Option[Int]))]:
      val selectedSlot: IntJoinTriplePredicate.Slot = IntJoinTriplePredicate.Slot.Key
      def keep(value: Int): Boolean = value > 0
      def apply(row: (Int, (Int, Option[Int]))): Boolean = keep(row._1)
    val filtered = DistCollection(Plan.FilterOp(joined.plan, predicate))
    val lowered = ColumnarPlanner.lower(filtered.plan).getOrElse(fail("expected a lowered filter"))
    val thrown = intercept[IllegalStateException] {
      ColumnarPlanner.runLowered(filtered.plan, lowered, QueryContext.compatibility)
    }
    thrown.getClass shouldBe classOf[IllegalStateException]
    intercept[IllegalStateException] {
      filtered.collect()
    }
  }

  it should "publish a second kernel pass for a string stack across morsels" in {
    val rows = dictionaryRows()
    val partitions = 2
    val once = DistCollection(rows, partitions).filterStringEquals("US")
    val stacked = once.filterStringIn("US", "FR")
    val expected = row(stacked.collect().toList)
    val onceExpected = row(once.collect().toList)
    val perPartition = ColumnBatches.cuts(rows.length / partitions, wideBatch).length
    perPartition should be > 1

    wide()
    val (onceCollected, onceBatches, onceVisits) = scanned(once.collect().toList)
    onceCollected shouldBe onceExpected
    onceVisits shouldBe (partitions * perPartition).toLong
    // Encode one batch per partition. The filter publishes one batch per morsel, then one
    // regroup because the partition is split.
    onceBatches shouldBe (partitions + partitions * perPartition + partitions).toLong

    val (collected, batches, visits) = scanned(stacked.collect().toList)
    collected shouldBe expected
    collected.exists(BatchCodec.isAbsent) shouldBe false
    collected should contain("US")
    visits should be > 1L
    // Survivors fit in one morsel, and regroup of that single batch is the batch itself.
    // The second filter adds one publish per partition.
    batches shouldBe onceBatches + partitions.toLong
    assertSurvivorsValid(stacked.plan)
  }

  it should "match the row path for pair, triple, and dictionary stacks across morsels" in {
    val pairRows = 18
    val keys = Array.tabulate(pairRows)(row => row - 1)
    val values = Array.tabulate(pairRows)(row => if (row == 1) 0 else row)
    val pairs = DistCollection
      .ofIntPairs(keys, values, 1)
      .filterKeys((key: Int) => key >= 0)
      .filterValues((value: Int) => value % 2 == 0)
    val pairExpected = row(pairs.collect().toList)
    wide()
    val (pairCollected, pairVisits) = counted(pairs.collect().toList)
    pairCollected shouldBe pairExpected
    pairCollected should contain((0, 0))
    pairCollected.exists(_._1 < 0) shouldBe false
    pairVisits should be > 1L
    assertSurvivorsValid(pairs.plan)

    val nullable = DistCollection(nullablePairs(), 1)
      .filterKeys((key: Int) => key % 2 == 0)
      .filterKeys((key: Int) => key >= 0)
    wide()
    val nullableOp = ColumnarPlanner.lower(nullable.plan).getOrElse(fail("expected a pair plan"))
    val nullableBatch = onlyBatch {
      ColumnarInterpreter.interpret(nullable.plan, nullableOp, preserveAbsence = true)
    }
    val decoded = BatchCodec.decodeNullableIntPairs(nullableBatch)
    decoded shouldBe Seq(
      (Some(4), None),
      (Some(0), Some(3)),
      (Some(2), Some(5)),
      (Some(6), Some(7)),
      (Some(8), Some(1)),
      (Some(10), Some(0)),
      (Some(12), Some(4)),
    )
    val nullableKeys = int32(nullableBatch, 0)
    val nullableValues = int32(nullableBatch, 1)
    decoded.zipWithIndex.foreach { (pair, row) =>
      val (_, value) = pair
      nullableKeys.isValid(row) shouldBe true
      nullableValues.isValid(row) shouldBe value.isDefined
      if (value.isEmpty) then nullableValues.values(row) shouldBe 0
    }

    val joinRows = 20
    val joinKeys = Array.tabulate(joinRows)(identity)
    val build = DistCollection.ofIntPairs(joinKeys, Array.tabulate(joinRows)(_ * 10), 1)
    val probe = DistCollection.ofIntPairs(joinKeys, Array.tabulate(joinRows)(identity), 1)
    val triples = build.join(probe).filterJoinKey(_ % 2 == 0).filterJoinLeft(_ % 20 == 0)
    wide()
    val tripleExpected = rowUnder(triples.collect().toList)
    val (tripleCollected, tripleVisits) = counted(triples.collect().toList)
    tripleCollected shouldBe tripleExpected
    tripleCollected should contain((0, (0, 0)))
    tripleCollected.exists(_._1 % 2 == 1) shouldBe false
    tripleVisits should be > 1L
    assertSurvivorsValid(triples.plan)

    val texts = DistCollection(dictionaryRows(), 2)
      .filterStringEquals("US")
      .filterStringIn("US", "FR")
    val textExpected = row(texts.collect().toList)
    wide()
    val (textCollected, textVisits) = counted(texts.collect().toList)
    textCollected shouldBe textExpected
    textCollected.foreach(text => BatchCodec.isAbsent(text) shouldBe false)
    textVisits should be > 1L
    assertSurvivorsValid(texts.plan)
  }

  private val wideBatch = 4

  private def onePartition(): Unit =
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(
      original.copy(
        columnarExecution = true,
        columnarBatchSize = 1024,
        threadPoolSize = 1,
        defaultShufflePartitions = 1,
      ),
    )

  private def wide(): Unit =
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(
      original.copy(
        columnarExecution = true,
        columnarBatchSize = wideBatch,
        threadPoolSize = 4,
        defaultShufflePartitions = 1,
      ),
    )

  private def counted[A](body: => A): (A, Long) =
    val (value, _, visits) = scanned(body)
    (value, visits)

  private def scanned[A](body: => A): (A, Long, Long) =
    ColumnMetrics.withSink(new CountingSink) {
      val value = body
      (value, ColumnMetrics.batchCount, ColumnMetrics.visitCount)
    }

  private def rowUnder[A](body: => A): A =
    val saved = ScarletConf.get
    try
      ScarletRuntime.get.shuffle.clear()
      ScarletConf.set(saved.copy(columnarExecution = false))
      body
    finally
      ScarletConf.set(saved)
      ScarletRuntime.get.shuffle.clear()

  private def assertSurvivorsValid(plan: Plan[_]): Unit =
    val op = ColumnarPlanner.lower(plan).getOrElse(fail("expected a columnar plan"))
    ColumnarInterpreter.batchesOf(ColumnarInterpreter.interpret(plan, op)).foreach { batch =>
      (0 until batch.length).foreach { row =>
        batch.columns.foreach(column => column.isValid(row) shouldBe true)
      }
    }

  private def int32(batch: ColumnBatch, ordinal: Int): Int32Column =
    batch.columns.lift(ordinal) match
      case Some(column: Int32Column) => column
      case other => fail(s"expected Int32 at $ordinal, got $other")

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def dictionaryRows(): Vector[String] =
    Vector("CA", "US", "CA", "GB", null, "US", "MX", "US", "ZZ", "US")

  private def nullablePairs(): Seq[(Int, Int)] =
    Seq(
      (1, 2),
      erased(Some(4), None),
      erased(None, Some(8)),
      (0, 3),
      (2, 5),
      (6, 7),
      (8, 1),
      (3, 3),
      (10, 0),
      (12, 4),
    )

  private def shape(plan: Plan[_]): String =
    arm()
    ColumnarPlanner.lower(plan).map(_.shape).getOrElse(fail("expected a columnar plan"))

  private def arm(): Unit =
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(
      original.copy(columnarExecution = true, columnarBatchSize = 1024, threadPoolSize = 1),
    )

  private def footprint[A](body: => A): (A, Long, Long, Long) =
    arm()
    measure(body)

  /** Same notes as [[footprint]] without replacing the caller's shuffle and batch settings. */
  private def footprintKeeping[A](body: => A): (A, Long, Long, Long) =
    measure(body)

  private def measure[A](body: => A): (A, Long, Long, Long) =
    ColumnMetrics.withSink(new CountingSink) {
      val value = body
      (value, ColumnMetrics.batchCount, ColumnMetrics.visitCount, ColumnMetrics.decodedValueCount)
    }

  private def published(body: => Unit): Long =
    footprint(body)._2

  private def row[A](body: => A): A =
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(original.copy(columnarExecution = false))
    body

  private def keepsAbsentOrUs(value: String): Boolean =
    BatchCodec.isAbsent(value) || isUs(value)

  private def isUs(value: String): Boolean =
    !BatchCodec.isAbsent(value) && Check.same(value, "US")

  private def onlyBatch(columns: ColumnarInterpreter.Columns): ColumnBatch =
    ColumnarInterpreter
      .batchesOf(columns)
      .lift(0)
      .getOrElse(fail("expected one batch"))

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def stringsWithNull(): Seq[String] =
    Seq("US", "CA", null, "US")

  private def nullPairs(): Seq[(Int, Int)] =
    Seq(
      (4, 8),
      erased(Some(1), None),
      erased(None, Some(9)),
      (0, 3),
    )

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def illTypedInt(predicate: Any): Int => Boolean =
    predicate.asInstanceOf[Int => Boolean]

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def erased(key: Option[Int], value: Option[Int]): (Int, Int) =
    val left: AnyRef = key match
      case Some(present) => Int.box(present)
      case None => null
    val right: AnyRef = value match
      case Some(present) => Int.box(present)
      case None => null
    Tuple2(left, right).asInstanceOf[(Int, Int)]
