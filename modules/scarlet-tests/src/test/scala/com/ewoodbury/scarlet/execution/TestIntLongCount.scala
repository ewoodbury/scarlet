package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.execution.SuiteFixtures.nullKeys

/**
 * `countByKey` after `mapValues` to long hashes the int key. The long value is not read.
 *
 * The fake leaves `lower` empty. A filter of the widening stays a value filter. A non-adding
 * `reduceByKey` of the bare widening is an int-long hash aggregate. `groupByKey` of the widening
 * lowers. A null key is dropped. The value function does not run.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Null",
  ),
)
class TestIntLongCount extends AnyFlatSpec with Matchers with SingleThreadColumnarLifecycle:

  it should "count keys after a value widens to long" in {
    val calls = new AtomicInteger
    val widen: Int => Long = value => {
      val _ = calls.incrementAndGet()
      if (value == 0) 1L << 40 else value.toLong
    }
    val rows = DatasetPlans.ofIntPairs(Array(1, 1, 2), Array(10, 20, 30), 2)
    val counted = rows.mapValues(widen).countByKey
    PhysicalPlanner.lower(counted.plan).map(_.shape) shouldBe Some(
      "CountByKey(Exchange(IntLongMapValue(Scan)))",
    )
    calls.set(0)
    counted.collect().toSeq.sortBy(_._1) shouldBe Seq((1, 2), (2, 1))
    calls.get() shouldBe 0

    val nullable = nullKeys.mapValues(widen).countByKey
    calls.set(0)
    nullable.collect().toSeq.sortBy(_._1) shouldBe Seq((1, 2), (2, 2))
    calls.get() shouldBe 0

    val widened = rows.mapValues(widen)
    PhysicalPlanner
      .lower(widened.filterValues((value: Long) => value > 0L).plan)
      .map(_.shape) shouldBe
      Some("FilterValue(IntLongMapValue(Scan))")
    PhysicalPlanner.lower(widened.groupByKey.plan).map(_.shape) shouldBe Some(
      "GroupByKey(Exchange(IntLongMapValue(Scan)))",
    )
    PhysicalPlanner
      .lower(widened.reduceByKey[Int, Long]((left: Long, _: Long) => left).plan)
      .map(_.shape) shouldBe Some("IntLongHashAggregate(Exchange(IntLongMapValue(Scan)))")
  }
