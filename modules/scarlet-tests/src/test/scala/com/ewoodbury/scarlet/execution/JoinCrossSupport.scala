package com.ewoodbury.scarlet.execution

import org.scalatest.Assertions
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*

/**
 * Shared cross-engine join generator used by the match-count and value-sum suites.
 *
 * Same shape as [[CrossEngineBench]]: keys `row % 1024`, ten probe copies, two filters.
 */
trait JoinCrossSupport extends Assertions with Matchers with RowPathSupport:

  protected def crossJoin(rows: Int): Dataset[(Int, (Int, Int))] =
    val groups = 1024
    val keys = Array.tabulate(rows)(row => row % groups)
    val values = lcg(rows)
    val left = DatasetPlans
      .ofIntPairs(keys, values, 2)
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
    val width = 10 * groups
    val right = DatasetPlans.ofIntPairs(
      Array.tabulate(width)(row => row % groups),
      Array.tabulate(width)(row => row % 100),
      2,
    )
    left.join(right)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  protected def lcg(count: Int): Array[Int] =
    val generated = new Array[Int](count)
    var index = 0
    var state = 0x12345678
    while (index < count) {
      state = state * 1664525 + 1013904223
      val mixed = state & 0x7fffffff
      generated(index) = (mixed % 2000001) - 1000000
      index += 1
    }
    generated

  /** Named erasure boundary. `Tuple2` keeps a null `Integer`; `(Int, Int)` would unbox it. */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"))
  protected def intPair(key: java.lang.Integer, value: java.lang.Integer): (Int, Int) =
    Tuple2(key, value).asInstanceOf[(Int, Int)]

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  protected def absentInt: java.lang.Integer = null

  protected def boxedInt(value: Int): java.lang.Integer = java.lang.Integer.valueOf(value)
