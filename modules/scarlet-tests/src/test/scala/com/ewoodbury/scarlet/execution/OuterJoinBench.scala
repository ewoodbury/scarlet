package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Plan, TypedJoin}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.local.LocalTaskScheduler

/**
 * Hash outer-join timing for the left, right and full outer joins of int, long, string and int-key
 * long-value pairs, one shuffle-hash plan each. Not a test. [[cgate2]] runs it and compares base
 * to head.
 *
 * The left input has `rows` rows over `rows / 2` keys, so each key repeats. The right input has
 * `rows / 2` rows with keys `3 j mod rows`, so about half of them have no partner. The action
 * interprets the lowered plan and counts the published rows. It does not decode a row. A plan that
 * does not lower to an outer node fails the run. The line per case is
 * `BENCH name=outer-KIND-SIDE-ROWS median_ms=M`, the median of the measured rounds.
 *
 * {{{
 * sbt -J-Xmx6g "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.OuterJoinBench"
 * }}}
 */
@SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Var"))
object OuterJoinBench:

  private val threads = 4
  private val sides = Vector("left", "right", "full")

  /** Rows, warmup rounds, measured rounds. A string join at 1e6 rows takes seconds a round. */
  private val sizes = Vector((100_000, 20, 41), (1_000_000, 8, 15))
  private val stringSizes = Vector((100_000, 20, 41), (300_000, 5, 11))

  private type Pairs[K, V] = Dataset[(K, V)]

  def main(args: Array[String]): Unit =
    val savedConf = EngineConfig.get
    val savedRuntime = ScarletRuntime.get
    val scheduler = new LocalTaskScheduler(threads)
    try
      EngineConfig.set(
        savedConf.copy(
          threadPoolSize = threads,
          columnarExecution = true,
          columnarBatchSize = 8192,
          defaultPartitions = 4,
          traceLowering = false,
        ),
      )
      ScarletRuntime.set(savedRuntime.copy(scheduler = scheduler))
      sizes.foreach((rows, warmup, rounds) => runSize(rows, warmup, rounds, text = false))
      stringSizes.foreach((rows, warmup, rounds) => runSize(rows, warmup, rounds, text = true))
    finally
      try scheduler.shutdown()
      finally
        EngineConfig.set(savedConf)
        ScarletRuntime.set(savedRuntime)

  private def runSize(rows: Int, warmup: Int, rounds: Int, text: Boolean): Unit =
    val leftKeys = Array.tabulate(rows)(row => row % (rows / 2))
    val leftValues = Array.tabulate(rows)(row => row % 1000)
    val rightKeys = Array.tabulate(rows / 2)(row => (3L * row % rows).toInt)
    val rightValues = Array.tabulate(rows / 2)(row => row % 100)
    if text then
      val strings = (
        DatasetPlans.fromIterable(
          leftKeys.indices.map(row => s"k${leftKeys(row)}" -> leftValues(row)),
          2,
        ),
        DatasetPlans.fromIterable(
          rightKeys.indices.map(row => s"k${rightKeys(row)}" -> rightValues(row)),
          2,
        ),
      )
      time("string", rows, warmup, rounds, strings)
    else
      val ints = (
        DatasetPlans.ofIntPairs(leftKeys, leftValues, 2),
        DatasetPlans.ofIntPairs(rightKeys, rightValues, 2),
      )
      val longs = (
        DatasetPlans.ofLongPairs(leftKeys.map(_.toLong), leftValues.map(_.toLong), 2),
        DatasetPlans.ofLongPairs(rightKeys.map(_.toLong), rightValues.map(_.toLong), 2),
      )
      val intLongs = (
        ints._1.mapValues((value: Int) => value.toLong),
        ints._2.mapValues((value: Int) => value.toLong),
      )
      time("int", rows, warmup, rounds, ints)
      time("long", rows, warmup, rounds, longs)
      time("intlong", rows, warmup, rounds, intLongs)

  private def time[K, V, W](
      kind: String,
      rows: Int,
      warmup: Int,
      rounds: Int,
      inputs: (Pairs[K, V], Pairs[K, W]),
  ): Unit =
    val (left, right) = inputs
    val hint = TypedJoin.hint(Some(Plan.JoinStrategy.ShuffleHash))
    sides.foreach { side =>
      val plan: Plan[?] = side match
        case "left" => TypedJoin.leftOuter(left.plan, right.plan, hint)
        case "right" => TypedJoin.rightOuter(left.plan, right.plan, hint)
        case _ => TypedJoin.fullOuter(left.plan, right.plan, hint)
      val op = PhysicalPlanner
        .lower(plan)
        .getOrElse(throw new IllegalStateException(s"outer-$kind-$side did not lower"))
      val samples = new Array[Long](rounds)
      var count = 0L
      var round = 0
      while round < warmup + rounds do
        ScarletRuntime.get.shuffle.clear()
        val start = System.nanoTime()
        val published = RunColumns.interpret(op) match
          case Executor.Columns.Outer(parts, _) =>
            parts.iterator.map(_.length.toLong).sum
          case other => throw new IllegalStateException(s"outer-$kind-$side gave $other")
        val nanos = System.nanoTime() - start
        if round >= warmup then samples(round - warmup) = nanos
        count = published
        round += 1
      val sorted = samples.sorted
      println(
        f"BENCH name=outer-$kind-$side-$rows median_ms=${sorted(rounds / 2).toDouble / 1e6}%.3f rows=$count",
      )
    }
