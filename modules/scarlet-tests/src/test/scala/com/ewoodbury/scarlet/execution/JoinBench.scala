package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink}
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Join harness shared by [[TestJoinBench]].
 *
 * [[digestOf]] runs one join and returns the multiset digest plus column batch and kernel counts.
 * Row and columnar digests must agree. [[columnarShape]] is the lowered tree, or `None` when the
 * plan stays on the row path. [[withJoinSettings]] restores `broadcastJoinThreshold` and
 * `enableSortMergeJoin` after the body, including when the body throws.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
object JoinBench:

  private[execution] val warmup = 2
  private[execution] val measure = 5

  private val allocRounds = 2
  private val batchSize = 8192
  private val shufflePartitions = 4

  private[execution] def checkHarness(): Unit =
    require(warmup == 2 && measure == 5, s"warmup=$warmup measure=$measure")
    require(warmup > 0 && allocRounds > 0, "warmup and allocation rounds must be positive")
    require(rankIndex(measure, 50) == 2, "p50 rank drifted")
    require(rankIndex(measure, 99) == measure - 1, "p99 rank drifted")
    require(rankIndex(measure, 50) < rankIndex(measure, 99), "p50 is not below p99")

  /** 1-based rank `ceil(percent / 100 * count)`, returned as a 0-based index. */
  private[execution] def rankIndex(count: Int, percent: Int): Int =
    val rank = (percent * count + 99) / 100
    math.max(1, math.min(count, rank)) - 1

  private[execution] def mean(samples: Array[Long]): Double =
    var index = 0
    var total = 0L
    while (index < samples.length) {
      total += samples(index)
      index += 1
    }
    total.toDouble / samples.length.toDouble

  /** Records `nanos` only when `record` is true, so warmup can call the same path. */
  private[execution] def assign(
      samples: Array[Long],
      round: Int,
      nanos: Long,
      record: Boolean,
  ): Unit =
    if (record) then samples(round) = nanos

  /**
   * Restores `broadcastJoinThreshold` and `enableSortMergeJoin` to the values from before the
   * call, including when `body` throws or changes them.
   */
  private[execution] def withJoinSettings[A](
      threshold: Long,
      sortMerge: Boolean,
      threads: Int,
      columnar: Boolean,
  )(body: => A): A =
    val current = EngineConfig.get
    try
      EngineConfig.set(
        current.copy(
          threadPoolSize = threads,
          columnarExecution = columnar,
          columnarBatchSize = batchSize,
          defaultPartitions = shufflePartitions,
          broadcastJoinThreshold = threshold,
          enableSortMergeJoin = sortMerge,
        ),
      )
      body
    finally
      val after = EngineConfig.get
      EngineConfig.set(
        after.copy(
          broadcastJoinThreshold = current.broadcastJoinThreshold,
          enableSortMergeJoin = current.enableSortMergeJoin,
        ),
      )

  private[execution] final case class Observation(
      digest: JoinDigest.Digest,
      batches: Long,
      visits: Long,
  )

  /**
   * One execution. The caller restores the process conf if this changed more than join settings.
   */
  private[execution] def digestOf(
      spec: JoinCases.JoinSpec,
      threads: Int,
      columnar: Boolean,
  ): Observation =
    val baseline = EngineConfig.get
    try
      withJoinSettings(spec.threshold, spec.sortMerge, threads, columnar) {
        val sink = new CountingSink
        val previous = ColumnMetrics.install(sink)
        try
          ScarletRuntime.get.shuffle.clear()
          val digest = JoinCases.digest(spec)
          Observation(digest, sink.batchCount, sink.visitCount)
        finally ColumnMetrics.restore(previous)
      }
    finally EngineConfig.set(baseline)

  /**
   * Lowered shape. `None` means `lower` left the plan on the row path. Sort-merge of int pairs,
   * including an outer join, lowers.
   */
  private[execution] def columnarShape(spec: JoinCases.JoinSpec): Option[String] =
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarExecution = true))
      PhysicalPlanner.lower(spec.plan).map(_.shape)
    finally EngineConfig.set(saved)
