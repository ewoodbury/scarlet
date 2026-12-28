package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.atomic.AtomicInteger

import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * The per-batch driver [[HashCount]], [[LongHashCount]], and [[StringHashCount]] share: argument
 * checks, the budget refusal, the partial combine, the exchange, and the call counters.
 *
 * Each kind keeps its own open-addressed table and its per-row scan loops, so this class only runs
 * once per batch or bucket. A kind supplies its key type, its key width for [[inputRowBytes]], how
 * a table is obtained (borrowed per thread or allocated), its exchange split, and its spill.
 */
private[scarlet] abstract class HashCountCore:

  /** The key column class of this kind. */
  type Col <: Column

  /** The key type [[requireKey]] accepts. */
  protected def keyType: LogicalType

  /** Bytes one stored key takes in [[inputRowBytes]]. */
  protected def keyBytes: Long

  /** The `(key, count)` batch of zero rows. */
  protected def empty: ColumnBatch

  protected def keysAt(batch: ColumnBatch, ordinal: Int): Col

  /** Count every present key of a non-empty column. The budget is already checked. */
  protected def countKeys(keys: Col): ColumnBatch

  /** Count the present keys at `ids(from until until)`. The budget is already checked. */
  protected def countAt(keys: Col, ids: Array[Int], from: Int, until: Int): ColumnBatch

  /** Add `(key, count)` rows where key and count are present. The budget is already checked. */
  protected def addWeights(keys: Col, weights: Int32Column): ColumnBatch

  protected def partition(
      combined: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch]

  protected def spill: HashCountSpillCore

  /** Runs after [[byKey]] and [[byKeySelected]], whether or not they throw. */
  protected def afterCombine(): Unit

  /**
   * Refuse a whole input before a partial combine. The default charges `rows` alone; a kind whose
   * estimate also needs the batches (a string dictionary) overrides this.
   */
  protected def refuseInput(rows: Long, batches: Vector[ColumnBatch]): Unit =
    val _ = batches
    refuse(rows)

  /**
   * Refuse one morsel or bucket from the keys it carries. The default charges `rows` alone; a kind
   * whose estimate also needs the key column's dictionary overrides this.
   */
  protected def refuseKeys(keys: Col, rows: Long): Unit =
    val _ = keys
    refuse(rows)

  /** The selections [[byKeySelected]] partial-counts. The default keeps them as given. */
  protected def keysOnlySelected(selected: Vector[Selected]): Vector[Selected] = selected

  /**
   * Count one batch. A null key is skipped. Column 1 is not read. An empty batch publishes an
   * empty count batch and does not allocate a table. A non-empty batch whose row estimate is over
   * the budget throws [[ClosedKernelRefusal]] before the table is allocated.
   */
  final def count(batch: ColumnBatch): ColumnBatch =
    requireKey(batch)
    val keys = keysAt(batch, 0)
    if (keys.length == 0) then empty
    else
      refuseKeys(keys, keys.length.toLong)
      countKeys(keys)

  /**
   * [[count]] over `rows(from until until)`. A null key in that prefix is skipped. Slots at
   * `count` and beyond are not read. An empty range publishes an empty count batch. A non-empty
   * range whose row estimate is over the budget throws [[ClosedKernelRefusal]] before the table is
   * allocated.
   */
  final def countSelected(selected: Selected, from: Int, until: Int): ColumnBatch =
    require(from >= 0, s"selection start must be >= 0, got $from")
    require(until >= from, s"selection end $until is before start $from")
    require(until <= selected.count, s"selection end $until exceeds count ${selected.count}")
    requireKey(selected.batch)
    val keys = keysAt(selected.batch, 0)
    if (until == from) then empty
    else
      refuseKeys(keys, (until - from).toLong)
      countAt(keys, selected.rows, from, until)

  /**
   * Partial-count each morsel, merge those partials per input batch, exchange on the key, then add
   * the partial counts in each bucket. An empty input is `numPartitions` empty count batches.
   *
   * The source value column is dropped before the morsel split, so the split does not copy it and
   * a null value is not unboxed. A budget that cannot hold one row refuses the input-row estimate
   * before that split, spill on or off. Otherwise every morsel, gather, and fold charges the
   * budget as it allocates, so an input whose distinct keys fit the budget completes whatever its
   * row count; spill on also spills an over-budget bucket after the exchange.
   */
  final def byKey(
      batches: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
      batchSize: Int,
  ): Vector[ColumnBatch] =
    requirePositive(numPartitions, parallelism, batchSize)
    val _ = byKeyCalls.incrementAndGet()
    if (batches.isEmpty) then Vector.fill(numPartitions)(empty)
    else
      try
        batches.foreach(requireKey)
        val rows = batches.iterator.map(_.length.toLong).sum
        if (refuseBeforeCombine) then refuseInput(rows, batches)
        val keysOnly = batches.map(batch => ColumnBatches.takeColumn(batch, 0))
        val combined = PartialCombine.perBatch(keysOnly, batchSize, parallelism, count, addCounts)
        exchange(combined, numPartitions, parallelism, batchSize)
      finally afterCombine()

  /**
   * [[byKey]] for a selection. Each live prefix is partial-counted, the dense partials are
   * exchanged, and each bucket adds those counts. Filtered rows die in the scan. An empty input is
   * `numPartitions` empty count batches. The budget check charges survivor rows, not the rows the
   * filter dropped. Spill matches [[byKey]]. The value column is not read.
   */
  final def byKeySelected(
      selected: Vector[Selected],
      numPartitions: Int,
      parallelism: Int,
      batchSize: Int,
  ): Vector[ColumnBatch] =
    val _ = byKeySelectedCalls.incrementAndGet()
    requirePositive(numPartitions, parallelism, batchSize)
    if (selected.isEmpty) then Vector.fill(numPartitions)(empty)
    else
      try
        selected.foreach(one => requireKey(one.batch))
        val rows = selected.iterator.map(_.count.toLong).sum
        if (refuseBeforeCombine) then refuseInput(rows, selected.map(_.batch))
        val combined = PartialCombine.perBatchSelected(
          keysOnlySelected(selected),
          batchSize,
          parallelism,
          (one, from, until) => countSelected(one, from, until),
          addCounts,
        )
        exchange(combined, numPartitions, parallelism, batchSize)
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
   * Estimated bytes of a count table for `rows` input keys.
   *
   * Every input row is charged as its own key: [[keyBytes]] plus one validity byte. The
   * open-addressed table is charged at [[ColumnHash.tableSize]] slots, each a key, an `Int` count,
   * an occupancy byte, and a slot index. The source value column is not included. Zero rows
   * publish an empty batch and allocate nothing, so the estimate is zero.
   */
  private[scarlet] final def inputRowBytes(rows: Long): Long =
    if (rows <= 0L) then 0L
    else
      val capped = if (rows > Int.MaxValue.toLong) Int.MaxValue else rows.toInt
      val slots = ColumnHash.tableSize(capped).toLong
      rows * (keyBytes + 1L) + slots * (keyBytes + 4L + 1L + 4L)

  /**
   * Exchange `(key, count)` partials and add each bucket.
   *
   * [[byKey]] finishes here. An empty vector is `numPartitions` empty count batches. A non-empty
   * vector is split by [[partition]] then added by [[addCounts]], or finished by [[spill]] when a
   * bucket is over the budget. This does not increment [[byKeyCallsForTest]].
   */
  private[scarlet] final def exchange(
      combined: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
      batchSize: Int,
  ): Vector[ColumnBatch] =
    if (combined.isEmpty) then Vector.fill(numPartitions)(empty)
    else
      val buckets = partition(combined, numPartitions, parallelism)
      val conf = EngineConfig.get
      if (buckets.exists(bucket => spill.exceeds(bucket, conf))) then
        buckets.map(bucket => spill.finish(bucket, parallelism, batchSize, conf))
      else MorselScheduler.map(buckets, parallelism)((_, bucket) => addCounts(bucket))

  /**
   * Add `(key, count)` partials. This reads the count this operator stored, not the source value.
   * A non-empty batch is refused before the table is allocated. [[spill]] folds with this kernel,
   * so a partial that does not fit throws [[ClosedKernelRefusal]] and does not allocate.
   */
  private[scarlet] final def addCounts(batch: ColumnBatch): ColumnBatch =
    if (batch.length == 0) then empty
    else
      val keys = keysAt(batch, 0)
      refuseKeys(keys, batch.length.toLong)
      val weights = ColumnHash.int32At(batch, 1)
      require(keys.length == weights.length, "key and count columns differ in length")
      addWeights(keys, weights)

  /** The enum compare is exact: any other key type, decimal included, falls back. */
  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  private[scarlet] final def requireKey(batch: ColumnBatch): Unit =
    batch.schema.headOption match
      case Some(found) if found == keyType => ()
      case Some(found) =>
        throw new ColumnarFallback(s"countByKey expects an $keyType key column, found $found")
      case None => throw new ColumnarFallback(s"countByKey expects an $keyType key column")

  /**
   * Whether the whole input is refused before a partial combine.
   *
   * Only a budget that cannot hold one row checks: every morsel would refuse in that case, and a
   * parallel morsel failure would report whichever morsel lost the race. The input count is what
   * the action already publishes for that budget. A budget that can hold one row skips this check,
   * spill on or off: morsels, gathers, and folds refuse themselves as they allocate, and an
   * over-budget bucket spills after the exchange when spill is on.
   */
  private[scarlet] def refuseBeforeCombine: Boolean =
    inputRowBytes(1L) > EngineConfig.get.spillBudgetBytes

  /**
   * Refuse before a table exists. This does not read
   * [[com.ewoodbury.scarlet.core.internal.EngineConfig.spillEnabled]]. The throw is not a
   * [[ColumnarFallback]], so the action fails instead of rerunning on rows. Callers skip the
   * whole-input call when a one-row table fits, spill on or off. A morsel, a partial combine, and
   * a spill fold still call this.
   */
  private[scarlet] final def refuse(rows: Long): Unit =
    val budget = EngineConfig.get.spillBudgetBytes
    val bytes = inputRowBytes(rows)
    if (bytes > budget) then throw new ClosedKernelRefusal(rows, bytes, budget)

  private def requirePositive(numPartitions: Int, parallelism: Int, batchSize: Int): Unit =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    require(batchSize > 0, s"batch size must be positive, got $batchSize")

  private val byKeyCalls = new AtomicInteger
  private val byKeySelectedCalls = new AtomicInteger
