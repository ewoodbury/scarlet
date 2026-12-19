package com.ewoodbury.scarlet.columnar

import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}

/**
 * Counts `(Int, _)` rows by key.
 *
 * Null keys are dropped. The value column is never read, so a null value still counts. Each
 * present key contributes one. The stored count is an `Int` and wraps on overflow, the same
 * two's-complement wrap [[HashReduce]] uses when it adds.
 *
 * [[byKey]] counts dense batches. [[byKeySelected]] counts a survivor index. Both partial-count
 * with [[PartialCombine]] and then exchange the `(key, count)` partials. The exchange does not see
 * the source rows. The partial combine before the exchange stays in memory.
 *
 * Spill is off unless [[com.ewoodbury.scarlet.core.ScarletConf.spillEnabled]] is set, and that
 * flag defaults off. A budget that cannot hold one row refuses the input row count up front, spill
 * on or off: every morsel would refuse, and the reported count is the input rather than whichever
 * morsel failed. [[refuse]] throws [[ClosedKernelRefusal]] when an estimate is over the budget,
 * and the action fails instead of rerunning on rows. A budget that can hold one row does not
 * charge the whole input: the partial path charges every morsel, gather, and fold as it allocates,
 * so an input whose distinct keys fit the budget completes whatever its row count, and one whose
 * distinct keys do not fit refuses mid-combine before the oversized table is allocated. [[count]]
 * and [[countSelected]] still refuse a whole batch whose estimate is over the budget. After the
 * exchange, a bucket at or under the budget is added in memory. A bucket over the budget is
 * finished by [[HashCountSpill]] when spill is on. A table that still does not fit throws
 * [[ClosedKernelRefusal]] before it is allocated. The running partial is `O(distinct keys)`.
 * [[inputRowBytes]] charges every row about to be inserted as its own key, which overestimates
 * when partials share a key.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
object HashCount extends HashCountCore:

  type Col = Int32Column
  protected def keyType: LogicalType = LogicalType.Int32
  protected def keyBytes: Long = 4L
  protected def empty: ColumnBatch = ColumnBatches.emptyIntPairs
  protected def keysAt(batch: ColumnBatch, ordinal: Int): Int32Column =
    ColumnHash.int32At(batch, ordinal)
  protected def partition(
      combined: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch] =
    HashExchange.partitionAll(combined, keyOrdinal = 0, numPartitions, parallelism)
  protected def spill: HashCountSpillCore = HashCountSpill
  protected def afterCombine(): Unit = releaseWorkers()

  protected def countKeys(keys: Int32Column): ColumnBatch =
    val table = borrow(keys.length)
    if (ColumnHash.fullyPresent(keys)) then table.scanDense(keys)
    else table.scanSparse(keys)
    table.compact()

  protected def countAt(keys: Int32Column, ids: Array[Int], from: Int, until: Int): ColumnBatch =
    val table = borrow(until - from)
    if (ColumnHash.fullyPresent(keys)) then table.scanDenseSelected(keys, ids, from, until)
    else table.scanSparseSelected(keys, ids, from, until)
    table.compact()

  protected def addWeights(keys: Int32Column, weights: Int32Column): ColumnBatch =
    val table = borrow(keys.length)
    if (ColumnHash.fullyPresent(keys) && ColumnHash.fullyPresent(weights)) then
      table.scanWeights(keys, weights)
    else table.scanWeightsSparse(keys, weights)
    table.compact()

  /**
   * Count keys a caller supplies. No key column is read and no value is stored.
   *
   * `rows` is the estimate [[count]] charges for one morsel. A non-positive estimate publishes an
   * empty pair batch and does not call `supply`. `supply` receives `add` and calls it once per
   * present key. A null key is the caller's to skip. A new key that does not fit doubles the
   * table; the scan kernels still refuse a full table. This is not [[byKey]]: nothing here is a
   * published pair project, and [[byKeyCallsForTest]] does not move.
   */
  private[scarlet] def partialKeys(rows: Int)(supply: (Int => Unit) => Unit): ColumnBatch =
    require(rows >= 0, s"row estimate must be >= 0, got $rows")
    if (rows == 0) then ColumnBatches.emptyIntPairs
    else
      refuse(rows.toLong)
      val table = borrow(rows)
      table.supplyKeys(supply)
      table.compact()

  /**
   * True when a batch key is missing, is not an int, or has a null inside its live prefix. Spare
   * bits past `length` are ignored. A sorted int-key batch with a null key asks here: the pair
   * kernel drops that row and the row path keeps it, so the callers that must agree ask the same
   * question.
   */
  def absentIntKey(batches: Vector[ColumnBatch]): Boolean =
    batches.exists { batch =>
      batch.columns.headOption match
        case Some(keys: Int32Column) => !liveIntKeys(keys)
        case _ => true
    }

  private def liveIntKeys(keys: Int32Column): Boolean =
    val live = keys.length
    val words = keys.validity.words
    val fullWords = live >>> 6
    val tail = live & 63
    val covered = fullWords + (if (tail == 0) then 0 else 1)
    words.length >= covered && Validity.livePresent(keys.validity, live)

  /**
   * One table per thread. A later batch on that thread clears occupied slots instead of zeroing a
   * new array. [[MorselScheduler]] drops the holder when a pool task returns. [[byKey]] and
   * [[byKeySelected]] drop the caller's holder.
   */
  private val locals: ThreadLocal[Table | Null] = new ThreadLocal[Table | Null]()
  private val allocatedTables = new AtomicLong
  private val reusedTables = new AtomicLong
  private val peakSlots = new AtomicInteger

  private[scarlet] def releaseWorkers(): Unit =
    locals.remove()

  /** Zeros the reuse counters and drops this thread's table. */
  private[columnar] def resetReuseForTest(): Unit =
    allocatedTables.set(0L)
    reusedTables.set(0L)
    peakSlots.set(0)
    releaseWorkers()

  /** Tables constructed since the last [[resetReuseForTest]], on every thread. */
  private[columnar] def tablesAllocatedForTest: Long = allocatedTables.get

  /** Batches that cleared an existing table instead of allocating one. */
  private[columnar] def tablesReusedForTest: Long = reusedTables.get

  /** Largest count table since [[resetReuseForTest]] or [[resetPeakForTest]], in slots. */
  private[columnar] def peakSlotsForTest: Int = peakSlots.get

  /** Clears [[peakSlotsForTest]] without touching the reuse counters. */
  private[columnar] def resetPeakForTest(): Unit =
    peakSlots.set(0)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def notePeak(slots: Int): Unit =
    var prev = peakSlots.get
    while (slots > prev && !peakSlots.compareAndSet(prev, slots)) do prev = peakSlots.get

  private def borrow(rows: Int): Table =
    val need = ColumnHash.tableSize(rows)
    locals.get() match
      case current: Table if current.accepts(need) =>
        val _ = reusedTables.incrementAndGet()
        current.clear()
        notePeak(current.slotCount)
        current
      case _ =>
        val created = new Table(need)
        locals.set(created)
        val _ = allocatedTables.incrementAndGet()
        notePeak(need)
        created

  private final class Table(initial: Int):
    private var capacity: Int = initial
    private var mask: Int = capacity - 1
    private var limit: Int = capacity >>> 1
    private var keys: Array[Int] = new Array[Int](capacity)
    private var counts: Array[Int] = new Array[Int](capacity)
    private var state: Array[Byte] = new Array[Byte](capacity)
    private var slots: Array[Int] = new Array[Int](capacity)
    private var occupied: Int = 0
    private var allowGrow: Boolean = false

    def accepts(need: Int): Boolean = keys.length >= need

    def slotCount: Int = keys.length

    /**
     * Drops every key this batch inserted. The arrays stay, so the next batch does not zero them.
     */
    def clear(): Unit =
      var cursor = 0
      val rows = occupied
      while (cursor < rows) {
        state(slots(cursor)) = 0
        cursor += 1
      }
      occupied = 0

    def scanDense(keyColumn: Int32Column): Unit =
      val keyValues = keyColumn.values
      val rows = keyColumn.length
      var row = 0
      while (row < rows) {
        add(keyValues(row), 1)
        row += 1
      }

    def scanSparse(keyColumn: Int32Column): Unit =
      val keyValues = keyColumn.values
      val keyWords = keyColumn.validity.words
      val rows = keyColumn.length
      var row = 0
      while (row < rows) {
        if (Validity.isSet(keyWords, row)) then add(keyValues(row), 1)
        row += 1
      }

    def scanDenseSelected(
        keyColumn: Int32Column,
        ids: Array[Int],
        from: Int,
        until: Int,
    ): Unit =
      val keyValues = keyColumn.values
      var slot = from
      while (slot < until) {
        add(keyValues(ids(slot)), 1)
        slot += 1
      }

    def scanSparseSelected(
        keyColumn: Int32Column,
        ids: Array[Int],
        from: Int,
        until: Int,
    ): Unit =
      val keyValues = keyColumn.values
      val keyWords = keyColumn.validity.words
      var slot = from
      while (slot < until) {
        val row = ids(slot)
        if (Validity.isSet(keyWords, row)) then add(keyValues(row), 1)
        slot += 1
      }

    def scanWeights(keyColumn: Int32Column, weightColumn: Int32Column): Unit =
      val keyValues = keyColumn.values
      val weightValues = weightColumn.values
      val rows = keyColumn.length
      var row = 0
      while (row < rows) {
        add(keyValues(row), weightValues(row))
        row += 1
      }

    def scanWeightsSparse(keyColumn: Int32Column, weightColumn: Int32Column): Unit =
      val keyValues = keyColumn.values
      val weightValues = weightColumn.values
      val keyWords = keyColumn.validity.words
      val weightWords = weightColumn.validity.words
      val rows = keyColumn.length
      var row = 0
      while (row < rows) {
        if (Validity.isSet(keyWords, row) && Validity.isSet(weightWords, row)) then
          add(keyValues(row), weightValues(row))
        row += 1
      }

    def compact(): ColumnBatch =
      val rows = occupied
      val outKeys = new Array[Int](rows)
      val outCounts = new Array[Int](rows)
      var cursor = 0
      while (cursor < rows) {
        val slot = slots(cursor)
        outKeys(cursor) = keys(slot)
        outCounts(cursor) = counts(slot)
        cursor += 1
      }
      val present = Validity.allValid(rows)
      new ColumnBatch(
        Vector(LogicalType.Int32, LogicalType.Int32),
        Vector(Int32Column.of(outKeys, present, rows), Int32Column.of(outCounts, present, rows)),
        rows,
      )

    /**
     * Hands `add` to `supply`. The lambda stays inside [[Table]] so `add` stays private. A new key
     * past the load limit doubles the arrays. Scan inserts leave [[allowGrow]] false and still
     * throw.
     */
    def supplyKeys(supply: (Int => Unit) => Unit): Unit =
      allowGrow = true
      try supply(key => add(key, 1))
      finally allowGrow = false

    private def add(key: Int, weight: Int): Unit =
      val slot = locate(key)
      if (state(slot) == 0) then
        if (occupied >= limit) then
          if (allowGrow) then
            grow()
            add(key, weight)
          else throw new IllegalStateException(s"hash count table is full at $occupied groups")
        else
          state(slot) = 1
          keys(slot) = key
          counts(slot) = weight
          slots(occupied) = slot
          occupied += 1
      else counts(slot) = counts(slot) + weight

    /** Doubles capacity and reinserts every live key. The new load limit holds the old keys. */
    private def grow(): Unit =
      val previousKeys = keys
      val previousCounts = counts
      val previousSlots = slots
      val previous = occupied
      val next = ColumnHash.doubled(capacity)
      capacity = next
      mask = next - 1
      limit = next >>> 1
      keys = new Array[Int](next)
      counts = new Array[Int](next)
      state = new Array[Byte](next)
      slots = new Array[Int](next)
      occupied = 0
      notePeak(next)
      var cursor = 0
      while (cursor < previous) {
        val oldSlot = previousSlots(cursor)
        add(previousKeys(oldSlot), previousCounts(oldSlot))
        cursor += 1
      }

    private def locate(key: Int): Int =
      var slot = ColumnHash.mix(key) & mask
      while (state(slot) != 0 && keys(slot) != key) slot = (slot + 1) & mask
      slot
