package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.atomic.AtomicInteger

import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * The per-batch driver [[HashReduce]] and [[LongHashReduce]] share: argument checks, the partial
 * combine, the exchange, the bucket spill choice, and the call counters.
 *
 * Each kind keeps its operator type, its open-addressed table, and every per-row loop, so this
 * class only runs once per batch or bucket. A kind supplies its one-batch reduce, its selected
 * reduce, its exchange split, its spill, and what runs after a combine.
 */
private[scarlet] abstract class HashReduceCore:

  /** The binary operator of this kind. */
  type Op

  /** The `(key, value)` batch of zero rows. */
  protected def emptyPairs: ColumnBatch

  /** Reduce key ordinal 0 by value ordinal 1. */
  protected def reduceBatch(batch: ColumnBatch, op: Op): ColumnBatch

  /** Reduce `one.rows(from until until)` by key ordinal 0 and value ordinal 1. */
  protected def reduceSelected(one: Selected, from: Int, until: Int, op: Op): ColumnBatch

  protected def partition(
      combined: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch]

  protected def spill: PairReduceSpill[Op]

  /** Runs after [[byKey]] and [[byKeySelected]], whether or not they throw. */
  protected def afterCombine(): Unit

  /**
   * Partial-reduce each morsel, merge those partials per input batch, exchange on the key, then
   * reduce each bucket. An empty input is `numPartitions` empty pair batches.
   *
   * Spill is off unless [[com.ewoodbury.scarlet.core.internal.EngineConfig.spillEnabled]] is set.
   * A bucket whose [[spill]] estimate is above
   * [[com.ewoodbury.scarlet.core.internal.EngineConfig.spillBudgetBytes]] is sub-partitioned,
   * written morsel by morsel, and folded with the one-batch reduce on the concatenation of the
   * running partial and the new one. That path runs one bucket at a time, so the bucket's file is
   * deleted before the next bucket opens a store. A run whose buckets all fit stays on
   * [[MorselScheduler]], including when spill is enabled and none of them exceed the budget. A
   * spilled bucket may change first-seen output order.
   */
  final def byKey(
      batches: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
      batchSize: Int,
      op: Op,
  ): Vector[ColumnBatch] =
    requirePositive(numPartitions, parallelism, batchSize)
    val _ = byKeyCalls.incrementAndGet()
    if (batches.isEmpty) then Vector.fill(numPartitions)(emptyPairs)
    else
      try
        val combined = PartialCombine.perBatch(
          batches,
          batchSize,
          parallelism,
          morsel => reduceBatch(morsel, op),
          partials => reduceBatch(partials, op),
        )
        reduceExchanged(combined, numPartitions, parallelism, batchSize, op)
      finally afterCombine()

  /**
   * [[byKey]] for a selection. Each live prefix is partial-reduced, the dense partials are
   * exchanged, and each bucket is reduced. Filtered rows die in the scan. An empty input is
   * `numPartitions` empty pair batches. Spill matches [[byKey]]: the bucket is dense partials, so
   * the estimate charges that length, not the survivor count.
   */
  final def byKeySelected(
      selected: Vector[Selected],
      numPartitions: Int,
      parallelism: Int,
      batchSize: Int,
      op: Op,
  ): Vector[ColumnBatch] =
    val _ = byKeySelectedCalls.incrementAndGet()
    requirePositive(numPartitions, parallelism, batchSize)
    if (selected.isEmpty) then Vector.fill(numPartitions)(emptyPairs)
    else
      try
        val combined = PartialCombine.perBatchSelected(
          selected,
          batchSize,
          parallelism,
          (one, from, until) => reduceSelected(one, from, until, op),
          partials => reduceBatch(partials, op),
        )
        reduceExchanged(combined, numPartitions, parallelism, batchSize, op)
      finally afterCombine()

  /** [[byKey]] entries since the last [[resetByKeyForTest]]. [[byKeySelected]] does not count. */
  private[scarlet] final def byKeyCallsForTest: Int = byKeyCalls.get

  /**
   * [[byKeySelected]] entries since the last [[resetByKeyForTest]]. [[byKey]] does not count.
   */
  private[scarlet] final def byKeySelectedCallsForTest: Int = byKeySelectedCalls.get

  /** Clears [[byKeyCallsForTest]] and [[byKeySelectedCallsForTest]]. */
  private[scarlet] final def resetByKeyForTest(): Unit =
    byKeyCalls.set(0)
    byKeySelectedCalls.set(0)

  /**
   * Exchange combined partials and reduce each bucket. Shared by [[byKey]], [[byKeySelected]], and
   * the projected pair reduces. [[byKey]] is not counted.
   */
  private[scarlet] final def reduceExchanged(
      combined: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
      batchSize: Int,
      op: Op,
  ): Vector[ColumnBatch] =
    val buckets = partition(combined, numPartitions, parallelism)
    val conf = EngineConfig.get
    if (buckets.exists(bucket => spill.exceeds(bucket, conf))) then
      buckets.map(bucket => spill.finish(bucket, parallelism, batchSize, conf, op))
    else MorselScheduler.map(buckets, parallelism)((_, bucket) => reduceBatch(bucket, op))

  private def requirePositive(numPartitions: Int, parallelism: Int, batchSize: Int): Unit =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    require(batchSize > 0, s"batch size must be positive, got $batchSize")

  private val byKeyCalls = new AtomicInteger
  private val byKeySelectedCalls = new AtomicInteger
