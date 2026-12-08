package com.ewoodbury.scarlet.columnar

import java.util.concurrent.atomic.AtomicInteger

/**
 * Whole-row dedupe for a single int, long, double, or string column.
 *
 * The input is scattered by value hash, so every duplicate of a value lands in one bucket for any
 * positive partition count. Each bucket is then deduped with an open-addressed set, which keeps
 * memory at `O(distinct values in the bucket)` and allocates nothing per row. A null is one
 * distinct value and survives exactly once; it is tracked by a flag rather than a sentinel, so a
 * real `0`, `0L`, or `""` cannot be confused with it. String buckets are concatenated before that
 * set is built, so a code compare is a string compare. A double uses `doubleToLongBits`, with
 * `-0.0` stored as `0.0`'s bits, because Scala `==` treats those two as the same value. `NaN` is
 * not inserted: Scala `==` says `NaN` is not `NaN`, so every `NaN` stays.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.ArrayEquals",
    "org.wartremover.warts.While",
    "org.wartremover.warts.Var",
  ),
)
object DistinctKernel:

  private val intsCalls = new AtomicInteger

  /** [[ints]] calls since the last [[resetIntsForTest]]. */
  private[scarlet] def intsCallsForTest: Int = intsCalls.get

  /** Clears [[intsCallsForTest]]. */
  private[scarlet] def resetIntsForTest(): Unit =
    intsCalls.set(0)

  /** Scatter `batches` by value and dedupe each output partition. */
  def ints(batches: Vector[ColumnBatch], partitions: Int): Vector[ColumnBatch] =
    val _ = intsCalls.incrementAndGet()
    require(partitions > 0, s"partitions must be positive, got $partitions")
    val buckets = Array.fill(partitions)(Vector.empty[ColumnBatch])
    batches.foreach { batch =>
      val scattered = HashExchange.partitionInt32(batch, 0, partitions, carryNullKeys = true)
      var part = 0
      while (part < partitions) {
        buckets(part) = buckets(part) :+ scattered(part)
        part += 1
      }
    }
    Vector.tabulate(partitions) { part =>
      val parts = buckets(part).filter(_.length > 0)
      if (parts.isEmpty) then BatchCodec.ints(Seq.empty)
      else dedupe(ColumnBatches.concat(parts))
    }

  /**
   * Scatter `batches` by string hash, keeping nulls, and dedupe each output partition. An empty
   * input is `partitions` empty string batches.
   */
  def strings(batches: Vector[ColumnBatch], partitions: Int): Vector[ColumnBatch] =
    require(partitions > 0, s"partitions must be positive, got $partitions")
    if (batches.isEmpty) then Vector.fill(partitions)(BatchCodec.strings(Seq.empty))
    else
      HashExchange
        .partitionAllUtf8(
          batches,
          keyOrdinal = 0,
          numPartitions = partitions,
          parallelism = 1,
          carryNullKeys = true,
        )
        .map(dedupeStrings)

  /**
   * Scatter `batches` by `Long.hashCode` and dedupe each output partition. A null is one value.
   */
  def longs(batches: Vector[ColumnBatch], partitions: Int): Vector[ColumnBatch] =
    require(partitions > 0, s"partitions must be positive, got $partitions")
    val buckets = Array.fill(partitions)(Vector.empty[ColumnBatch])
    batches.foreach { batch =>
      val scattered = HashExchange.partitionInt64(batch, 0, partitions, carryNullKeys = true)
      var part = 0
      while (part < partitions) do
        buckets(part) = buckets(part) :+ scattered(part)
        part += 1
    }
    Vector.tabulate(partitions) { part =>
      val parts = buckets(part).filter(_.length > 0)
      if (parts.isEmpty) then BatchCodec.longs(Seq.empty)
      else dedupeLongs(ColumnBatches.concat(parts))
    }

  /**
   * Scatter `batches` by the canonical bits of each double and dedupe each output partition.
   * `-0.0` shares `0.0`'s bucket and set slot. Every `NaN` is kept.
   */
  def doubles(batches: Vector[ColumnBatch], partitions: Int): Vector[ColumnBatch] =
    require(partitions > 0, s"partitions must be positive, got $partitions")
    val buckets = Array.fill(partitions)(Vector.empty[ColumnBatch])
    batches.foreach { batch =>
      val scattered = scatterDoubles(batch, partitions)
      var part = 0
      while (part < partitions) do
        buckets(part) = buckets(part) :+ scattered(part)
        part += 1
    }
    Vector.tabulate(partitions) { part =>
      val parts = buckets(part).filter(_.length > 0)
      if (parts.isEmpty) then BatchCodec.float64s(Seq.empty)
      else dedupeDoubles(ColumnBatches.concat(parts))
    }

  private def dedupe(batch: ColumnBatch): ColumnBatch =
    val keys = ColumnHash.int32At(batch, 0)
    val table = new IntSet(batch.length)
    firsts(batch, keys, row => table.add(keys.values(row)))

  /**
   * One bucket, one dictionary: [[HashExchange.partitionAllUtf8]] concatenates the bucket before
   * this runs, so a code compare is a string compare.
   */
  private def dedupeStrings(batch: ColumnBatch): ColumnBatch =
    val keys = ColumnKernel.asUtf8(ColumnKernel.columnAt(batch, 0), 0)
    val table = new IntSet(batch.length)
    firsts(batch, keys, row => table.add(keys.codes(row)))

  private def dedupeLongs(batch: ColumnBatch): ColumnBatch =
    val keys = ColumnKernel.asInt64(ColumnKernel.columnAt(batch, 0), 0)
    val table = new LongSet(batch.length)
    firsts(batch, keys, row => table.add(keys.values(row)))

  private def dedupeDoubles(batch: ColumnBatch): ColumnBatch =
    val keys = ColumnKernel.asFloat64(ColumnKernel.columnAt(batch, 0), 0)
    val table = new LongSet(batch.length)
    firsts(
      batch,
      keys,
      row => java.lang.Double.isNaN(keys.values(row)) || table.add(canonicalBits(keys.values(row))),
    )

  /**
   * The first row of each value that `fresh` admits, and the first null row, gathered in row
   * order. A null is a flag, not a key, and its slot stores the zero of the kind.
   */
  private inline def firsts(
      batch: ColumnBatch,
      keys: Column,
      inline fresh: Int => Boolean,
  ): ColumnBatch =
    val (rows, words) = (batch.length, keys.validity.words)
    val kept = new Array[Int](rows)
    var hasNull = false
    var written = 0
    var row = 0
    while (row < rows) do
      val present = Validity.isSet(words, row)
      if (if present then fresh(row) else !hasNull) then
        hasNull = hasNull || !present
        kept(written) = row
        written += 1
      row += 1
    val column = ColumnBatches.gather(keys, kept, written, written)
    new ColumnBatch(batch.schema, Vector(column), written)

  /**
   * `-0.0` bits are `Long.MinValue`. Scala `==` treats that value as `0.0`, whose bits are `0`.
   */
  private def canonicalBits(value: Double): Long =
    val bits = java.lang.Double.doubleToLongBits(value)
    if (bits == Long.MinValue) then 0L else bits

  private def scatterDoubles(batch: ColumnBatch, partitions: Int): Vector[ColumnBatch] =
    val keys = ColumnKernel.asFloat64(ColumnKernel.columnAt(batch, 0), 0)
    val rows = batch.length
    if (partitions == 1) then Vector(batch)
    else
      val dest = new Array[Int](rows)
      val counts = new Array[Int](partitions)
      val values = keys.values
      val words = keys.validity.words
      var row = 0
      while (row < rows) do
        val part =
          if (Validity.isSet(words, row)) then
            Math.floorMod(java.lang.Long.hashCode(canonicalBits(values(row))), partitions)
          else 0
        dest(row) = part
        counts(part) += 1
        row += 1
      val outputs = counts.map(count => new Array[Double](count))
      val outWords = counts.map(count => Validity.allocate(count))
      val cursor = new Array[Int](partitions)
      row = 0
      while (row < rows) do
        val part = dest(row)
        val at = cursor(part)
        outputs(part)(at) = values(row)
        if (Validity.isSet(words, row)) then Validity.setBit(outWords(part), at)
        cursor(part) = at + 1
        row += 1
      Vector.tabulate(partitions) { part =>
        val column = Float64Column.of(
          outputs(part),
          Validity.fromWords(outWords(part), counts(part)),
          counts(part),
        )
        new ColumnBatch(batch.schema, Vector(column), counts(part))
      }

  /** Open-addressed int set. A parallel `used` word keeps every int value legal, including 0. */
  private final class IntSet(rows: Int):
    private var keys = new Array[Int](nextPowerOfTwo(math.max(4, rows)))
    private var used = new Array[Boolean](keys.length)
    private var size = 0

    def add(value: Int): Boolean =
      if (size * 2 >= keys.length) then grow()
      var slot = mix(value) & (keys.length - 1)
      while (used(slot)) do
        if (keys(slot) == value) then return false
        slot = (slot + 1) & (keys.length - 1)
      used(slot) = true
      keys(slot) = value
      size += 1
      true

    private def grow(): Unit =
      val oldKeys = keys
      val oldUsed = used
      keys = new Array[Int](oldKeys.length * 2)
      used = new Array[Boolean](keys.length)
      var index = 0
      while (index < oldKeys.length) do
        if (oldUsed(index)) then
          var slot = mix(oldKeys(index)) & (keys.length - 1)
          while (used(slot)) do slot = (slot + 1) & (keys.length - 1)
          used(slot) = true
          keys(slot) = oldKeys(index)
        index += 1

    private def mix(value: Int): Int =
      val hash = value * 0x9e3779b1
      hash ^ (hash >>> 16)

  /** Open-addressed long set. A parallel `used` word keeps every long legal, including `0L`. */
  /** Open-addressing long set; [[WideDistinct]] counts with it too. */
  private[columnar] final class LongSet(rows: Int):
    private var keys = new Array[Long](nextPowerOfTwo(math.max(4, rows)))
    private var used = new Array[Boolean](keys.length)
    private var size = 0

    def count: Long = size.toLong

    def add(value: Long): Boolean =
      if (size * 2 >= keys.length) then grow()
      var slot = mix(value) & (keys.length - 1)
      while (used(slot)) do
        if (keys(slot) == value) then return false
        slot = (slot + 1) & (keys.length - 1)
      used(slot) = true
      keys(slot) = value
      size += 1
      true

    private def grow(): Unit =
      val oldKeys = keys
      val oldUsed = used
      keys = new Array[Long](oldKeys.length * 2)
      used = new Array[Boolean](keys.length)
      var index = 0
      while (index < oldKeys.length) do
        if (oldUsed(index)) then
          var slot = mix(oldKeys(index)) & (keys.length - 1)
          while (used(slot)) do slot = (slot + 1) & (keys.length - 1)
          used(slot) = true
          keys(slot) = oldKeys(index)
        index += 1

    private def mix(value: Long): Int =
      val hash = value * 0x9e3779b97f4a7c15L
      val mixed = hash ^ (hash >>> 32)
      mixed.toInt

  private def nextPowerOfTwo(value: Int): Int =
    var size = 1
    while (size < value) do size <<= 1
    size
