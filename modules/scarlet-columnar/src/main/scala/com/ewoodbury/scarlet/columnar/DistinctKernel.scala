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
private[scarlet] object DistinctKernel:

  private val intsCalls = new AtomicInteger

  /** [[ints]] calls since the last [[resetIntsForTest]]. */
  private[scarlet] def intsCallsForTest: Int = intsCalls.get

  /** Clears [[intsCallsForTest]]. */
  private[scarlet] def resetIntsForTest(): Unit =
    intsCalls.set(0)

  /** Scatter `batches` by value and dedupe each output partition. */
  def ints(batches: Vector[ColumnBatch], partitions: Int): Vector[ColumnBatch] =
    val _ = intsCalls.incrementAndGet()
    bucketed(batches, partitions, BatchCodec.ints(Seq.empty), dedupe)(
      HashExchange.partitionInt32(_, 0, partitions, carryNullKeys = true),
    )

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
    bucketed(batches, partitions, BatchCodec.longs(Seq.empty), dedupeLongs)(
      HashExchange.partitionInt64(_, 0, partitions, carryNullKeys = true),
    )

  /**
   * Scatter `batches` by the canonical bits of each double and dedupe each output partition.
   * `-0.0` shares `0.0`'s bucket and set slot. Every `NaN` is kept.
   */
  def doubles(batches: Vector[ColumnBatch], partitions: Int): Vector[ColumnBatch] =
    bucketed(batches, partitions, BatchCodec.float64s(Seq.empty), dedupeDoubles)(
      scatterDoubles(_, partitions),
    )

  /** Scatters each batch, then dedupes each bucket's batches as one, or `empty` for none. */
  private def bucketed(
      batches: Vector[ColumnBatch],
      partitions: Int,
      empty: => ColumnBatch,
      dedupeOne: ColumnBatch => ColumnBatch,
  )(scatter: ColumnBatch => Seq[ColumnBatch]): Vector[ColumnBatch] =
    require(partitions > 0, s"partitions must be positive, got $partitions")
    val buckets = Array.fill(partitions)(Vector.empty[ColumnBatch])
    batches.foreach { batch =>
      scatter(batch).zipWithIndex.foreach { (chunk, part) =>
        buckets(part) = buckets(part) :+ chunk
      }
    }
    buckets.toVector.map { bucket =>
      val parts = bucket.filter(_.length > 0)
      if (parts.isEmpty) then empty else dedupeOne(ColumnBatches.concat(parts))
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
      val dest = Array.tabulate(rows) { row =>
        if (Validity.isSet(keys.validity.words, row)) then
          Math.floorMod(java.lang.Long.hashCode(canonicalBits(keys.values(row))), partitions)
        else 0
      }
      val counts = new Array[Int](partitions)
      dest.foreach(part => counts(part) += 1)
      val ids = counts.map(count => new Array[Int](count))
      val cursor = new Array[Int](partitions)
      dest.indices.foreach { row =>
        ids(dest(row))(cursor(dest(row))) = row
        cursor(dest(row)) += 1
      }
      Vector.tabulate(partitions) { part =>
        val column = ColumnBatches.gather(keys, ids(part), counts(part), counts(part))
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

  /**
   * Canonical ids for binary values, compared by bytes. Id 0 is reserved for a null slot; equal
   * bytes from any batch share one id. The table copies each distinct value once into a flat byte
   * arena, so a grouped distinct count stores only an int id per group and allocates nothing per
   * row.
   */
  private[columnar] final class BinaryIntern:
    private var cap = 16
    private var size = 0
    private var slots = new Array[Int](cap)
    private var hashes = new Array[Int](cap)
    private var starts = new Array[Int](cap)
    private var lengths = new Array[Int](cap)
    private var bytes = new Array[Byte](64)
    private var usedBytes = 0

    def count: Long = size.toLong

    def idOf(column: BinaryColumn, row: Int): Int =
      val start = column.offsets(row)
      idOf(column.bytes, start, column.offsets(row + 1) - start)

    def find(column: BinaryColumn, row: Int): Int =
      val start = column.offsets(row)
      find(column.bytes, start, column.offsets(row + 1) - start)

    def idOf(source: Array[Byte], sourceStart: Int, length: Int): Int =
      val hash = hashBytes(source, sourceStart, length)
      val found = findWithHash(hash, source, sourceStart, length)
      if found != 0 then found
      else
        if (size + 1) * 10 > cap * 7 then grow()
        val id = size + 1
        val start = usedBytes
        if usedBytes + length > bytes.length then growBytes(usedBytes + length)
        System.arraycopy(source, sourceStart, bytes, start, length)
        usedBytes += length
        hashes(id - 1) = hash
        starts(id - 1) = start
        lengths(id - 1) = length
        slots(emptySlot(hash)) = id
        size += 1
        id

    def find(source: Array[Byte], sourceStart: Int, length: Int): Int =
      findWithHash(hashBytes(source, sourceStart, length), source, sourceStart, length)

    private def findWithHash(
        hash: Int,
        source: Array[Byte],
        sourceStart: Int,
        length: Int,
    ): Int =
      var slot = mix(hash) & (cap - 1)
      var found = 0
      while found == 0 && slots(slot) != 0 do
        val id = slots(slot)
        if hashes(id - 1) == hash && sameBytes(id, source, sourceStart, length) then found = id
        else slot = (slot + 1) & (cap - 1)
      found

    private def emptySlot(hash: Int): Int =
      var slot = mix(hash) & (cap - 1)
      while slots(slot) != 0 do slot = (slot + 1) & (cap - 1)
      slot

    private def sameBytes(
        id: Int,
        source: Array[Byte],
        sourceStart: Int,
        length: Int,
    ): Boolean =
      if lengths(id - 1) != length then false
      else
        val start = starts(id - 1)
        var index = 0
        var same = true
        while index < length && same do
          if bytes(start + index) != source(sourceStart + index) then same = false
          index += 1
        same

    private def hashBytes(source: Array[Byte], start: Int, length: Int): Int =
      var hash = 1
      var index = 0
      while index < length do
        hash = 31 * hash + source(start + index)
        index += 1
      hash

    private def mix(hash: Int): Int =
      val mixed = hash * 0x9e3779b1
      mixed ^ (mixed >>> 16)

    private def grow(): Unit =
      cap *= 2
      slots = new Array[Int](cap)
      hashes = java.util.Arrays.copyOf(hashes, cap)
      starts = java.util.Arrays.copyOf(starts, cap)
      lengths = java.util.Arrays.copyOf(lengths, cap)
      var id = 0
      while id < size do
        var slot = mix(hashes(id)) & (cap - 1)
        while slots(slot) != 0 do slot = (slot + 1) & (cap - 1)
        slots(slot) = id + 1
        id += 1

    private def growBytes(needed: Int): Unit =
      var next = math.max(64, bytes.length * 2)
      while next < needed do next *= 2
      bytes = java.util.Arrays.copyOf(bytes, next)

  /** Canonical ids for UUID values; equal pairs of longs share one id. Id 0 is a null slot. */
  private[columnar] final class UuidIntern:
    private var cap = 16
    private var size = 0
    private var slots = new Array[Int](cap)
    private var hashes = new Array[Int](cap)
    private var msbs = new Array[Long](cap)
    private var lssbs = new Array[Long](cap)

    def count: Long = size.toLong

    def idOf(column: UuidColumn, row: Int): Int = idOf(column.msbs(row), column.lssbs(row))

    def find(column: UuidColumn, row: Int): Int = find(column.msbs(row), column.lssbs(row))

    def idOf(msb: Long, lsb: Long): Int =
      val hash = hashPair(msb, lsb)
      val found = findWithHash(hash, msb, lsb)
      if found != 0 then found
      else
        if (size + 1) * 10 > cap * 7 then grow()
        val id = size + 1
        hashes(id - 1) = hash
        msbs(id - 1) = msb
        lssbs(id - 1) = lsb
        slots(emptySlot(hash)) = id
        size += 1
        id

    def find(msb: Long, lsb: Long): Int =
      findWithHash(hashPair(msb, lsb), msb, lsb)

    private def findWithHash(hash: Int, msb: Long, lsb: Long): Int =
      var slot = mix(hash) & (cap - 1)
      var found = 0
      while found == 0 && slots(slot) != 0 do
        val id = slots(slot)
        if hashes(id - 1) == hash && msbs(id - 1) == msb && lssbs(id - 1) == lsb then found = id
        else slot = (slot + 1) & (cap - 1)
      found

    private def emptySlot(hash: Int): Int =
      var slot = mix(hash) & (cap - 1)
      while slots(slot) != 0 do slot = (slot + 1) & (cap - 1)
      slot

    private def hashPair(msb: Long, lsb: Long): Int =
      val first = msb * 0x9e3779b97f4a7c15L
      val second = lsb * 0xc2b2ae3d27d4eb4fL
      val mixed = (first ^ (first >>> 32)) * 31L + (second ^ (second >>> 32))
      (mixed ^ (mixed >>> 32)).toInt

    private def mix(hash: Int): Int =
      val mixed = hash * 0x9e3779b1
      mixed ^ (mixed >>> 16)

    private def grow(): Unit =
      cap *= 2
      slots = new Array[Int](cap)
      hashes = java.util.Arrays.copyOf(hashes, cap)
      msbs = java.util.Arrays.copyOf(msbs, cap)
      lssbs = java.util.Arrays.copyOf(lssbs, cap)
      var id = 0
      while id < size do
        var slot = mix(hashes(id)) & (cap - 1)
        while slots(slot) != 0 do slot = (slot + 1) & (cap - 1)
        slots(slot) = id + 1
        id += 1

  private def nextPowerOfTwo(value: Int): Int =
    var size = 1
    while (size < value) do size <<= 1
    size
