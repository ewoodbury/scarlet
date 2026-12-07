package com.ewoodbury.scarlet.columnar

/**
 * The count-sum driver [[LongCountSum]], [[IntLongCountSum]] and [[StringCountSum]] share.
 *
 * A null key is dropped. A null value increments the count and is not added. The sum of an
 * all-null group is `0` and valid. The count is stored as a `Long` and narrowed to `Int` at
 * decode, the same two's-complement wrap the row path uses. The sum is a `Long`.
 *
 * Partials are combined per input batch, exchanged on the key, then merged. Empty input is
 * `numPartitions` empty batches. There is no spill path. Each kind keeps its own primitive table
 * ([[CountSumTable]]) and expands [[scanRows]] in its own object.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] abstract class CountSumCore:

  protected def keyType: LogicalType

  /** An empty key column of [[keyType]]. */
  protected def emptyKeys: Column

  protected def partition(
      combined: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch]

  /** One source batch of `(key, value)`. */
  protected def partial(batch: ColumnBatch): ColumnBatch

  /** Merge `(key, count, sum)` partials. Every column of a published partial is present. */
  protected def merge(batch: ColumnBatch): ColumnBatch

  protected final def schema: Vector[LogicalType] =
    Vector(keyType, LogicalType.Int64, LogicalType.Int64)

  /**
   * Partial-aggregate each morsel, merge those partials per input batch, exchange on the key, then
   * merge each bucket. An empty input is `numPartitions` empty count-sum batches.
   */
  private[scarlet] final def byKey(
      batches: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
      batchSize: Int,
  ): Vector[ColumnBatch] =
    require(numPartitions > 0, s"numPartitions must be positive, got $numPartitions")
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    require(batchSize > 0, s"batch size must be positive, got $batchSize")
    if (batches.isEmpty) then Vector.fill(numPartitions)(emptyBatch())
    else
      val combined = PartialCombine.perBatch(batches, batchSize, parallelism, partial, merge)
      finish(combined, numPartitions, parallelism)

  private def finish(
      combined: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch] =
    if (combined.isEmpty) then Vector.fill(numPartitions)(emptyBatch())
    else
      val buckets = partition(combined, numPartitions, parallelism)
      MorselScheduler.map(buckets, parallelism)((_, bucket) => merge(bucket))

  protected final def emptyBatch(): ColumnBatch =
    val present = Validity.allValid(0)
    val empty = Int64Column.of(Array.emptyLongArray, present, 0)
    new ColumnBatch(schema, Vector(emptyKeys, empty, empty), 0)

  /**
   * `(key, count, sum)` rows. `count` is the low 32 bits of the stored `Long`. `maxRows` caps the
   * prefix. A zero cap or an empty batch returns an empty sequence. Keys in a published batch are
   * present.
   */
  private[columnar] inline def decodeRows[C, K](batch: ColumnBatch, maxRows: Int)(
      inline keyColumn: ColumnBatch => C,
  )(inline keyAt: (C, Int) => K): Seq[(K, Int, Long)] =
    val live = math.min(math.max(maxRows, 0), batch.length)
    if (live == 0) then Seq.empty
    else
      val keys = keyColumn(batch)
      val counts = ColumnHash.int64At(batch, 1)
      val sums = ColumnHash.int64At(batch, 2)
      ColumnMetrics.decoded(live)
      Seq.tabulate(live)(row => (keyAt(keys, row), counts.values(row).toInt, sums.values(row)))

  /**
   * One add per row of `keys`: `present(row)` when both cells are set, `missing(row)` for a null
   * value on a present key, nothing for a null key. Fully present columns skip validity. Each loop
   * is a local def, so it lifts to its own method: one loop per JIT unit, and the caller keeps one
   * call.
   */
  private[columnar] inline def scanRows(keys: Column, values: Column)(
      inline present: Int => Unit,
      inline missing: Int => Unit,
  ): Unit =
    def denseRows(rows: Int): Unit =
      var row = 0
      while (row < rows) {
        present(row)
        row += 1
      }
    def sparseRows(rows: Int, keyWords: Array[Long], valueWords: Array[Long]): Unit =
      var row = 0
      while (row < rows) {
        if (Validity.isSet(keyWords, row)) then
          if (Validity.isSet(valueWords, row)) then present(row) else missing(row)
        row += 1
      }
    def scan(): Unit =
      if (ColumnHash.fullyPresent(keys) && ColumnHash.fullyPresent(values)) then
        denseRows(keys.length)
      else sparseRows(keys.length, keys.validity.words, values.validity.words)
    scan()

/** Open-addressing `(key, count, sum)` tables, one per key width. Probing is linear. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object CountSumTable:

  /**
   * `Int` keys: an `Int32` value, or a code of `dictionary` (one dictionary per table), published
   * as a [[DictUtf8Column]]. The probe mixes the key itself, which is `Integer.hashCode`.
   */
  final class IntKeys(capacity: Int, kind: String, dictionary: Option[Array[String]]):
    private val mask: Int = capacity - 1
    private val limit: Int = capacity >>> 1
    private val keys: Array[Int] = new Array[Int](capacity)
    private val counts: Array[Long] = new Array[Long](capacity)
    private val sums: Array[Long] = new Array[Long](capacity)
    private val state: Array[Byte] = new Array[Byte](capacity)
    private val slots: Array[Int] = new Array[Int](capacity)
    private var occupied: Int = 0

    def addPresent(key: Int, value: Long): Unit =
      val slot = ensure(key)
      counts(slot) += 1L
      sums(slot) += value

    def addMissing(key: Int): Unit =
      val slot = ensure(key)
      counts(slot) += 1L

    def addPartial(key: Int, count: Long, sum: Long): Unit =
      val slot = ensure(key)
      counts(slot) += count
      sums(slot) += sum

    /** Folds `(key, count, sum)` partials of `[0, rows)`. */
    def addPartials(keys: Array[Int], counts: Array[Long], sums: Array[Long], rows: Int): Unit =
      var row = 0
      while (row < rows) {
        addPartial(keys(row), counts(row), sums(row))
        row += 1
      }

    /** Groups in first-seen order. */
    def compact(schema: Vector[LogicalType]): ColumnBatch =
      val rows = occupied
      val outKeys = new Array[Int](rows)
      val outCounts = new Array[Long](rows)
      val outSums = new Array[Long](rows)
      var cursor = 0
      while (cursor < rows) {
        val slot = slots(cursor)
        outKeys(cursor) = keys(slot)
        outCounts(cursor) = counts(slot)
        outSums(cursor) = sums(slot)
        cursor += 1
      }
      val present = Validity.allValid(rows)
      new ColumnBatch(
        schema,
        Vector(
          dictionary match
            case Some(strings) => DictUtf8Column.of(strings, outKeys, present, rows)
            case None => Int32Column.of(outKeys, present, rows)
          ,
          Int64Column.of(outCounts, present, rows),
          Int64Column.of(outSums, present, rows),
        ),
        rows,
      )

    /** First sight of `key` stores a zero count and a zero sum. The caller then adds. */
    private def ensure(key: Int): Int =
      var slot = ColumnHash.mix(key) & mask
      while (state(slot) != 0 && keys(slot) != key) slot = (slot + 1) & mask
      if (state(slot) == 0) then
        if (occupied >= limit) then
          throw new IllegalStateException(s"$kind count-sum table is full at $occupied groups")
        state(slot) = 1
        keys(slot) = key
        slots(occupied) = slot
        occupied += 1
      slot

  /** `Long` keys, probed with `Long.hashCode`. Two longs that share a hash code stay distinct. */
  final class LongKeys(capacity: Int):
    private val mask: Int = capacity - 1
    private val limit: Int = capacity >>> 1
    private val keys: Array[Long] = new Array[Long](capacity)
    private val counts: Array[Long] = new Array[Long](capacity)
    private val sums: Array[Long] = new Array[Long](capacity)
    private val state: Array[Byte] = new Array[Byte](capacity)
    private val slots: Array[Int] = new Array[Int](capacity)
    private var occupied: Int = 0

    def addPresent(key: Long, value: Long): Unit =
      val slot = ensure(key)
      counts(slot) += 1L
      sums(slot) += value

    def addMissing(key: Long): Unit =
      val slot = ensure(key)
      counts(slot) += 1L

    def addPartial(key: Long, count: Long, sum: Long): Unit =
      val slot = ensure(key)
      counts(slot) += count
      sums(slot) += sum

    /** Folds `(key, count, sum)` partials of `[0, rows)`. */
    def addPartials(keys: Array[Long], counts: Array[Long], sums: Array[Long], rows: Int): Unit =
      var row = 0
      while (row < rows) {
        addPartial(keys(row), counts(row), sums(row))
        row += 1
      }

    /** Groups in first-seen order. */
    def compact(schema: Vector[LogicalType]): ColumnBatch =
      val rows = occupied
      val outKeys = new Array[Long](rows)
      val outCounts = new Array[Long](rows)
      val outSums = new Array[Long](rows)
      var cursor = 0
      while (cursor < rows) {
        val slot = slots(cursor)
        outKeys(cursor) = keys(slot)
        outCounts(cursor) = counts(slot)
        outSums(cursor) = sums(slot)
        cursor += 1
      }
      val present = Validity.allValid(rows)
      new ColumnBatch(
        schema,
        Vector(
          Int64Column.of(outKeys, present, rows),
          Int64Column.of(outCounts, present, rows),
          Int64Column.of(outSums, present, rows),
        ),
        rows,
      )

    /** First sight of `key` stores a zero count and a zero sum. The caller then adds. */
    private def ensure(key: Long): Int =
      var slot = ColumnHash.mix(java.lang.Long.hashCode(key)) & mask
      while (state(slot) != 0 && keys(slot) != key) slot = (slot + 1) & mask
      if (state(slot) == 0) then
        if (occupied >= limit) then
          throw new IllegalStateException(s"long count-sum table is full at $occupied groups")
        state(slot) = 1
        keys(slot) = key
        slots(occupied) = slot
        occupied += 1
      slot
