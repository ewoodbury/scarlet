package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.atomic.AtomicInteger

import com.ewoodbury.scarlet.core.internal.{HeapArrays, Reservation}

/**
 * Whole-row dedupe for a single int, long, double, or string column.
 *
 * The input is scattered by value hash, so every duplicate of a value lands in one bucket for any
 * positive partition count. Each bucket is then deduped with an open-addressed set, which keeps
 * memory at `O(distinct values in the bucket)` and allocates nothing per row. A null is one
 * distinct value and survives exactly once; it is tracked by a flag rather than a sentinel, so a
 * real `0`, `0L`, or `""` cannot be confused with it. Each bucket is deduped across its scattered
 * slices without concatenating them first; string slices are unified by interning their dictionary
 * strings into one dictionary as survivors are gathered. A double uses `doubleToLongBits`, with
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
    bucketedAcross(batches, partitions, BatchCodec.ints(Seq.empty), dedupeInts)(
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
      bucketedAcross(batches, partitions, BatchCodec.strings(Seq.empty), dedupeStringsAcross)(
        HashExchange.partitionUtf8(_, 0, partitions, carryNullKeys = true),
      )

  /**
   * Scatter `batches` by `Long.hashCode` and dedupe each output partition. A null is one value.
   */
  def longs(batches: Vector[ColumnBatch], partitions: Int): Vector[ColumnBatch] =
    bucketedAcross(batches, partitions, BatchCodec.longs(Seq.empty), dedupeLongsAcross)(
      HashExchange.partitionInt64(_, 0, partitions, carryNullKeys = true),
    )

  /**
   * Scatter `batches` by the canonical bits of each double and dedupe each output partition.
   * `-0.0` shares `0.0`'s bucket and set slot. Every `NaN` is kept.
   */
  def doubles(batches: Vector[ColumnBatch], partitions: Int): Vector[ColumnBatch] =
    bucketedAcross(batches, partitions, BatchCodec.float64s(Seq.empty), dedupeDoublesAcross)(
      scatterDoubles(_, partitions),
    )

  /**
   * Scatters each batch, then dedupes each bucket's slices without concatenating them, or `empty`.
   */
  private def bucketedAcross(
      batches: Vector[ColumnBatch],
      partitions: Int,
      empty: => ColumnBatch,
      dedupeBucket: Array[ColumnBatch] => ColumnBatch,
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
      if (parts.isEmpty) then empty else dedupeBucket(parts.toArray)
    }

  /** Scatters each batch, then dedupes each bucket's batches as one, or `empty` for none. */
  private[columnar] def bucketed(
      batches: Vector[ColumnBatch],
      partitions: Int,
      empty: => ColumnBatch,
      dedupeOne: ColumnBatch => ColumnBatch,
  )(scatter: ColumnBatch => Seq[ColumnBatch]): Vector[ColumnBatch] =
    bucketedAcross(
      batches,
      partitions,
      empty,
      slices => dedupeOne(ColumnBatches.concat(slices.toVector)),
    )(scatter)

  /** Largest table `ColumnHash.nextPowerOfTwo` can return without a negative size. */
  private[columnar] val maxSetCapacity: Int = 1 << 30

  /**
   * Capacity hint above `rows`, computed in `Long` and capped at [[maxSetCapacity]], so a batch
   * above about 716M rows cannot overflow `Int` or make `nextPowerOfTwo` return a negative size.
   */
  private[columnar] def capacityHint(rows: Int): Int =
    math.min(rows.toLong * 3L / 2L + 1L, maxSetCapacity.toLong).toInt

  /** Capacity hint above a row total, capped the same way as [[capacityHint]]. */
  private[columnar] def capacityHintForTotal(total: Long): Int =
    if total >= maxSetCapacity.toLong then maxSetCapacity
    else math.min(total * 3L / 2L, maxSetCapacity.toLong).toInt

  private def dedupeInts(slices: Array[ColumnBatch]): ColumnBatch =
    val columns = slices.map(batch => ColumnHash.int32At(batch, 0)).toArray
    val table = new IntSet(capacityHintForTotal(slices.map(_.length).sum.toLong))
    val kept = walkSlices(columns, (column, row) => table.add(column.values(row)))
    val column = gatherMany(columns, kept)(_.values)(Int32Column.of)
    new ColumnBatch(slices(0).schema, Vector(column), kept.written)

  private def dedupeLongsAcross(slices: Array[ColumnBatch]): ColumnBatch =
    val columns =
      slices.map(batch => ColumnKernel.asInt64(ColumnKernel.columnAt(batch, 0), 0)).toArray
    val table = new LongSet(capacityHintForTotal(slices.map(_.length).sum.toLong))
    val kept = walkSlices(columns, (column, row) => table.add(column.values(row)))
    val column = gatherMany(columns, kept)(_.values)(Int64Column.of)
    new ColumnBatch(slices(0).schema, Vector(column), kept.written)

  private def dedupeDoublesAcross(slices: Array[ColumnBatch]): ColumnBatch =
    val columns =
      slices.map(batch => ColumnKernel.asFloat64(ColumnKernel.columnAt(batch, 0), 0)).toArray
    val table = new LongSet(capacityHintForTotal(slices.map(_.length).sum.toLong))
    val kept = walkSlices(
      columns,
      (column, row) =>
        java.lang.Double.isNaN(column.values(row)) || table.add(canonicalBits(column.values(row))),
    )
    val column = gatherMany(columns, kept)(_.values)(Float64Column.of)
    new ColumnBatch(slices(0).schema, Vector(column), kept.written)

  /**
   * Dedupe string slices by interning each dictionary string into one dictionary as survivors are
   * gathered, so slices never need a common dictionary first. First-seen order within the bucket
   * is preserved; a null is one value, stored as code 0 with a clear validity bit.
   */
  private def dedupeStringsAcross(slices: Array[ColumnBatch]): ColumnBatch =
    val builder = DictUtf8Column.Words.withExpected(16)
    val table = new IntSet(capacityHintForTotal(slices.map(_.length).sum.toLong))
    val total = slices.map(_.length).sum
    val codes = new Array[Int](total)
    val present = new Array[Boolean](total)
    var hasNull = false
    var written = 0
    slices.foreach { batch =>
      val keys = ColumnKernel.asUtf8(ColumnKernel.columnAt(batch, 0), 0)
      val dictionary = keys.dictionary
      val words = keys.validity.words
      var row = 0
      while (row < batch.length) do
        if (Validity.isSet(words, row)) then
          val code = builder.intern(dictionary(keys.codes(row)))
          if (table.add(code)) then
            codes(written) = code
            present(written) = true
            written += 1
        else if (!hasNull) then
          hasNull = true
          codes(written) = 0
          written += 1
        row += 1
    }
    val column = DictUtf8Column.of(
      builder.toArray,
      codes.slice(0, written),
      Validity.packed(present.slice(0, written)),
      written,
    )
    new ColumnBatch(slices(0).schema, Vector(column), written)

  /** Kept rows across slices, in first-seen order: `slices(slice).length` row `row`. */
  private final class Kept(total: Int):
    val slices = new Array[Int](total)
    val rows = new Array[Int](total)
    var written = 0

  /**
   * Walk every slice in order, keeping the first row of each value that `fresh` admits and the
   * first null row. A null is a flag, not a key.
   */
  private inline def walkSlices[C <: Column](
      columns: Array[C],
      inline fresh: (C, Int) => Boolean,
  ): Kept =
    val kept = new Kept(columns.map(_.length).sum)
    var hasNull = false
    var slice = 0
    while (slice < columns.length) do
      val column = columns(slice)
      val words = column.validity.words
      var row = 0
      while (row < column.length) do
        if (if Validity.isSet(words, row) then fresh(column, row) else !hasNull) then
          hasNull = hasNull || !Validity.isSet(words, row)
          kept.slices(kept.written) = slice
          kept.rows(kept.written) = row
          kept.written += 1
        row += 1
      slice += 1
    kept

  /** Gathers `kept` rows from several source columns into one, in kept order. */
  private inline def gatherMany[V: scala.reflect.ClassTag, C <: Column](
      columns: Array[C],
      kept: Kept,
  )(inline valuesOf: C => Array[V])(inline build: (Array[V], Validity, Int) => C): C =
    val values = new Array[V](kept.written)
    val allPresent = columns.forall(column => Validity.livePresent(column.validity, column.length))
    val validity =
      if (allPresent) then Validity.allValid(kept.written)
      else
        val words = Validity.allocate(kept.written)
        var slot = 0
        while (slot < kept.written) do
          val column = columns(kept.slices(slot))
          val row = kept.rows(slot)
          if (Validity.isSet(column.validity.words, row)) then
            values(slot) = valuesOf(column)(row)
            Validity.setBit(words, slot)
          slot += 1
        Validity.fromWords(words, kept.written)
    if (allPresent) then
      var slot = 0
      while (slot < kept.written) do
        values(slot) = valuesOf(columns(kept.slices(slot)))(kept.rows(slot))
        slot += 1
    // Absent slots keep the array default, as `ColumnBatches.gather` does.
    build(values, validity, kept.written)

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
  private[columnar] final class IntSet(rows: Int, room: Reservation = new Reservation(None)):
    private var keys = new Array[Int](ColumnHash.nextPowerOfTwo(math.max(4, rows)))
    private var used = new Array[Boolean](keys.length)
    private var size = 0
    room.set(bytesOf(keys.length))

    def count: Long = size.toLong

    def contains(value: Int): Boolean =
      var slot = ColumnHash.mixHash(value) & (keys.length - 1)
      while (used(slot)) do
        if (keys(slot) == value) then return true
        slot = (slot + 1) & (keys.length - 1)
      false

    def add(value: Int): Boolean =
      if (size * 4 >= keys.length * 3) then grow()
      var slot = ColumnHash.mixHash(value) & (keys.length - 1)
      while (used(slot)) do
        if (keys(slot) == value) then return false
        slot = (slot + 1) & (keys.length - 1)
      used(slot) = true
      keys(slot) = value
      size += 1
      true

    private def bytesOf(length: Int): Long =
      HeapArrays.bytes(length, 4) + HeapArrays.bytes(length, 1)

    private def grow(): Unit =
      if keys.length >= maxSetCapacity then
        throw new IllegalStateException("distinct set cannot grow past 2^30 slots")
      val oldKeys = keys
      val oldUsed = used
      room.set(bytesOf(oldKeys.length * 2))
      keys = new Array[Int](oldKeys.length * 2)
      used = new Array[Boolean](keys.length)
      var index = 0
      while (index < oldKeys.length) do
        if (oldUsed(index)) then
          var slot = ColumnHash.mixHash(oldKeys(index)) & (keys.length - 1)
          while (used(slot)) do slot = (slot + 1) & (keys.length - 1)
          used(slot) = true
          keys(slot) = oldKeys(index)
        index += 1

  /** Open-addressing long set; [[WideDistinct]] counts with it too. */
  private[columnar] final class LongSet(rows: Int, room: Reservation = new Reservation(None)):
    private var keys = new Array[Long](ColumnHash.nextPowerOfTwo(math.max(4, rows)))
    private var size = 0
    private var threshold = keys.length * 3 / 4
    private var hasZero = false
    room.set(HeapArrays.bytes(keys.length, 8))

    def count: Long = size.toLong

    def contains(value: Long): Boolean =
      if value == 0L then hasZero
      else
        val mask = keys.length - 1
        var slot = ColumnHash.mixLong(value) & mask
        while true do
          val current = keys(slot)
          if current == value then return true
          if current == 0L then return false
          slot = (slot + 1) & mask
        false

    def add(value: Long): Boolean =
      if value == 0L then
        if hasZero then false
        else
          hasZero = true
          size += 1
          true
      else
        val mask = keys.length - 1
        var slot = ColumnHash.mixLong(value) & mask
        while true do
          val current = keys(slot)
          if current == value then return false
          if current == 0L then
            if size >= threshold then
              grow()
              val grownMask = keys.length - 1
              var grown = ColumnHash.mixLong(value) & grownMask
              while keys(grown) != 0L do grown = (grown + 1) & grownMask
              keys(grown) = value
            else keys(slot) = value
            size += 1
            return true
          slot = (slot + 1) & mask
        false

    private def grow(): Unit =
      if keys.length >= maxSetCapacity then
        throw new IllegalStateException("distinct set cannot grow past 2^30 slots")
      val oldKeys = keys
      room.set(HeapArrays.bytes(oldKeys.length * 2, 8))
      keys = new Array[Long](oldKeys.length * 2)
      threshold = keys.length * 3 / 4
      val mask = keys.length - 1
      var index = 0
      while (index < oldKeys.length) do
        val value = oldKeys(index)
        if (value != 0L) then
          var slot = ColumnHash.mixLong(value) & mask
          while (keys(slot) != 0L) do slot = (slot + 1) & mask
          keys(slot) = value
        index += 1

  /**
   * The open-addressed slot table shared by the intern tables below: ids are stored by mixed hash,
   * id 0 is the null slot, and every payload lives in the subclass's own arrays indexed by
   * `id - 1`. The probe, empty-slot walk, and rehash live here; only the stored value and its
   * equality test differ between subclasses.
   */
  private[columnar] abstract class InternTable(room: Reservation = new Reservation(None)):
    protected var cap = 16
    protected var size = 0
    protected var slots = new Array[Int](cap)
    protected var hashes = new Array[Int](cap)

    def count: Long = size.toLong

    /** Bytes of the slot and hash arrays at `cap`, plus the subclass payload at that cap. */
    protected def bytesOf(atCap: Int): Long =
      HeapArrays.bytes(atCap, 4) * 2L + payloadBytes(atCap)

    /** Bytes of the subclass payload arrays at `cap`. */
    protected def payloadBytes(atCap: Int): Long = 0L

    protected inline def findWithHash(hash: Int, inline matches: Int => Boolean): Int =
      var slot = ColumnHash.mixHash(hash) & (cap - 1)
      var found = 0
      while found == 0 && slots(slot) != 0 do
        val id = slots(slot)
        if hashes(id - 1) == hash && matches(id) then found = id
        else slot = (slot + 1) & (cap - 1)
      found

    protected def emptySlot(hash: Int): Int =
      var slot = ColumnHash.mixHash(hash) & (cap - 1)
      while slots(slot) != 0 do slot = (slot + 1) & (cap - 1)
      slot

    protected def insert(id: Int, hash: Int): Unit =
      hashes(id - 1) = hash
      slots(emptySlot(hash)) = id
      size += 1

    protected def grow(): Unit =
      room.set(bytesOf(cap * 2))
      cap *= 2
      slots = new Array[Int](cap)
      growPayload()
      var id = 0
      while id < size do
        slots(emptySlot(hashes(id))) = id + 1
        id += 1

    /**
     * Copies `hashes` and the subclass payload arrays to `cap`, preserving every id below `size`.
     */
    protected def growPayload(): Unit

  /**
   * Canonical ids for binary values, compared by bytes. Id 0 is reserved for a null slot; equal
   * bytes from any batch share one id. The table copies each distinct value once into a flat byte
   * arena, so a grouped distinct count stores only an int id per group and allocates nothing per
   * row.
   */
  private[columnar] final class BinaryIntern(room: Reservation = new Reservation(None))
      extends InternTable(room):
    private var starts = new Array[Int](cap)
    private var lengths = new Array[Int](cap)
    private var bytes = new Array[Byte](64)
    private var usedBytes = 0
    room.set(bytesOf(cap))

    protected override def payloadBytes(atCap: Int): Long =
      HeapArrays.bytes(atCap, 4) * 2L + HeapArrays.bytes(bytes.length, 1)

    def idOf(column: BinaryColumn, row: Int): Int =
      val start = column.offsets(row)
      idOf(column.bytes, start, column.offsets(row + 1) - start)

    def find(column: BinaryColumn, row: Int): Int =
      val start = column.offsets(row)
      find(column.bytes, start, column.offsets(row + 1) - start)

    def idOf(source: Array[Byte], sourceStart: Int, length: Int): Int =
      val hash = hashBytes(source, sourceStart, length)
      val found = findWithHash(hash, id => sameBytes(id, source, sourceStart, length))
      if found != 0 then found
      else
        if (size + 1) * 10 > cap * 7 then grow()
        val id = size + 1
        val start = usedBytes
        if usedBytes + length > bytes.length then growBytes(usedBytes + length)
        System.arraycopy(source, sourceStart, bytes, start, length)
        usedBytes += length
        starts(id - 1) = start
        lengths(id - 1) = length
        insert(id, hash)
        id

    def find(source: Array[Byte], sourceStart: Int, length: Int): Int =
      findWithHash(
        hashBytes(source, sourceStart, length),
        id => sameBytes(id, source, sourceStart, length),
      )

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

    protected override def growPayload(): Unit =
      hashes = java.util.Arrays.copyOf(hashes, cap)
      starts = java.util.Arrays.copyOf(starts, cap)
      lengths = java.util.Arrays.copyOf(lengths, cap)

    private def growBytes(needed: Int): Unit =
      var next = math.max(64, bytes.length * 2)
      while next < needed do next *= 2
      room.add(HeapArrays.bytes(next, 1) - HeapArrays.bytes(bytes.length, 1))
      bytes = java.util.Arrays.copyOf(bytes, next)

  /** Canonical ids for UUID values; equal pairs of longs share one id. Id 0 is a null slot. */
  private[columnar] final class UuidIntern(room: Reservation = new Reservation(None))
      extends InternTable(room):
    private var msbs = new Array[Long](cap)
    private var lssbs = new Array[Long](cap)
    room.set(bytesOf(cap))

    protected override def payloadBytes(atCap: Int): Long = HeapArrays.bytes(atCap, 8) * 2L

    def idOf(column: UuidColumn, row: Int): Int = idOf(column.msbs(row), column.lssbs(row))

    def find(column: UuidColumn, row: Int): Int = find(column.msbs(row), column.lssbs(row))

    def idOf(msb: Long, lsb: Long): Int =
      val hash = hashPair(msb, lsb)
      val found = findWithHash(hash, id => msbs(id - 1) == msb && lssbs(id - 1) == lsb)
      if found != 0 then found
      else
        if (size + 1) * 10 > cap * 7 then grow()
        val id = size + 1
        msbs(id - 1) = msb
        lssbs(id - 1) = lsb
        insert(id, hash)
        id

    def find(msb: Long, lsb: Long): Int =
      findWithHash(hashPair(msb, lsb), id => msbs(id - 1) == msb && lssbs(id - 1) == lsb)

    private def hashPair(msb: Long, lsb: Long): Int =
      val first = msb * 0x9e3779b97f4a7c15L
      val second = lsb * 0xc2b2ae3d27d4eb4fL
      val mixed = (first ^ (first >>> 32)) * 31L + (second ^ (second >>> 32))
      (mixed ^ (mixed >>> 32)).toInt

    protected override def growPayload(): Unit =
      hashes = java.util.Arrays.copyOf(hashes, cap)
      msbs = java.util.Arrays.copyOf(msbs, cap)
      lssbs = java.util.Arrays.copyOf(lssbs, cap)
