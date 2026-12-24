package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.Assertions
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.{Partition, Plan}

/**
 * Shared int-pair sources and adapters used by the count, slot, and physical-plan suites.
 *
 * A null key becomes `nullKey`. A present key is incremented. `productElement` keeps a null value,
 * so both paths see it.
 */
trait IntPairSources extends Assertions with Matchers with RowPathSupport:

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Throw",
    ),
  )
  protected def shiftNullKey(calls: AtomicInteger, nullKey: Int): ((Int, Int)) => (Int, Int) =
    pair => {
      val _ = calls.incrementAndGet()
      val product = pair.asInstanceOf[Product]
      val value = product.productElement(1)
      val key = product.productElement(0) match
        case null => nullKey
        case present: Int => present + 1
        case other => throw new IllegalArgumentException(s"pair map saw $other")
      Tuple2(Int.box(key), value).asInstanceOf[(Int, Int)]
    }

  /** A present key equal to `dropped` becomes null. The value stays. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Equals",
      "org.wartremover.warts.Null",
    ),
  )
  protected def dropIntKey(calls: AtomicInteger, dropped: Int): ((Int, Int)) => (Int, Int) =
    pair => {
      val _ = calls.incrementAndGet()
      val key = if (pair._1 == dropped) null else Int.box(pair._1)
      Tuple2(key, Int.box(pair._2)).asInstanceOf[(Int, Int)]
    }

  /** A present pair witnesses the scan, then a null value. The key stays present. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  protected def nullIntValueSource(): Dataset[(Int, Int)] =
    def cell(key: Int, value: Any): (Int, Int) =
      Tuple2(Int.box(key), value).asInstanceOf[(Int, Int)]
    DatasetPlans(Plan.Source(Seq(Partition(Seq(cell(4, 4), cell(1, null))))))

  /**
   * A present pair witnesses the column. A later null key stays absent. The value is a present
   * int, so `mapValues` can declare `Int => Int`.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  protected def nullIntKeySource(): Dataset[(Int, Int)] =
    def cell(key: Any, value: Int): (Int, Int) =
      Tuple2(key, Int.box(value)).asInstanceOf[(Int, Int)]
    DatasetPlans(
      Plan.Source(
        Seq(
          Partition(Seq(cell(1, 4), cell(null, 9), cell(1, 5), cell(2, -1))),
          Partition(Seq(cell(2, 6), cell(null, 8))),
        ),
      ),
    )
