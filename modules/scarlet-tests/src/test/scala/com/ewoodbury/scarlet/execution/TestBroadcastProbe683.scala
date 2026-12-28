package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.execution.SuiteFixtures.{absent, pair}

/**
 * Broadcast joins build the build table once and probe every probe batch against it in parallel.
 * These cases pin the long and string broadcast arms over several probe partitions, including
 * duplicate build keys and keys present on only one side.
 */
class TestBroadcastProbe683 extends OuterColumnarSuite("broadcast-probe"):

  "a long broadcast join" should "match over several probe partitions with duplicate build keys" in {
    val left = DatasetPlans.ofLongPairs(
      Array(1L, 2L, 1L, 3L, 4L, 2L),
      Array(10L, 20L, 11L, 30L, 40L, 21L),
      4,
    )
    val right = DatasetPlans.ofLongPairs(
      Array(1L, 2L, 5L),
      Array(100L, 200L, 500L),
      2,
    )
    val joined = left.broadcastJoin(right).collect().toList
    joined should contain theSameElementsAs Seq(
      (1L, (10L, 100L)),
      (1L, (11L, 100L)),
      (2L, (20L, 200L)),
      (2L, (21L, 200L)),
    )
  }

  "a string broadcast join" should "match over several probe partitions with duplicate build keys" in {
    val left = DatasetPlans.fromIterable(
      Seq("a" -> 1, "b" -> 2, "a" -> 3, "c" -> 4, "b" -> 5),
      4,
    )
    val right = DatasetPlans.fromIterable(
      Seq("a" -> 10, "b" -> 20, "d" -> 40),
      2,
    )
    val joined = left.broadcastJoin(right).collect().toList
    joined should contain theSameElementsAs Seq(
      "a" -> ((1, 10)),
      "a" -> ((3, 10)),
      "b" -> ((2, 20)),
      "b" -> ((5, 20)),
    )
  }

  "a long broadcast join with a null build key" should "drop the null key over several probe partitions" in {
    val left = DatasetPlans.fromIterable(
      Seq(
        pair(absent, java.lang.Long.valueOf(99L)),
        pair(java.lang.Long.valueOf(1L), java.lang.Long.valueOf(10L)),
      ),
      4,
    )
    val right = DatasetPlans.ofLongPairs(Array(1L), Array(100L), 2)
    left.broadcastJoin(right).collect().toList should contain theSameElementsAs Seq(
      (1L, (10L, 100L)),
    )
  }

  "a long broadcast join with an empty probe" should "return no rows" in {
    val left = DatasetPlans.ofLongPairs(Array.empty[Long], Array.empty[Long], 2)
    val right = DatasetPlans.ofLongPairs(Array(1L), Array(100L), 1)
    left.broadcastJoin(right).collect().toList shouldBe empty
  }
