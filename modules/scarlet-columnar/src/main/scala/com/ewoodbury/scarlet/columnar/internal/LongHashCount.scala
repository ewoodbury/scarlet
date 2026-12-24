package com.ewoodbury.scarlet.columnar.internal

/**
 * Counts `(Long, _)` rows by key.
 *
 * Null keys are dropped. The value column is never read, so a null value still counts. Each
 * present key contributes one. The stored count is an `Int` and wraps on overflow, the same
 * two's-complement wrap [[HashCount]] uses when it adds. The count is not widened to `Long`.
 *
 * [[byKey]] counts dense batches. [[byKeySelected]] counts a survivor index. Both partial-count
 * with [[PartialCombine]] and then exchange the `(Long, Int)` partials with
 * [[HashExchange.partitionAllInt64]]. The exchange does not see the source rows. The partial
 * combine before the exchange stays in memory.
 *
 * Spill is off unless [[com.ewoodbury.scarlet.core.internal.EngineConfig.spillEnabled]] is set,
 * and that flag defaults off. A budget that cannot hold one row refuses the input row count up
 * front, spill on or off: every morsel would refuse, and the reported count is the input rather
 * than whichever morsel failed. [[refuse]] throws [[ClosedKernelRefusal]] when an estimate is over
 * the budget, and the action fails instead of rerunning on rows. A budget that can hold one row
 * does not charge the whole input: the partial path charges every morsel, gather, and fold as it
 * allocates, so an input whose distinct keys fit the budget completes whatever its row count, and
 * one whose distinct keys do not fit refuses mid-combine before the oversized table is allocated.
 * [[count]] and [[countSelected]] still refuse a whole batch whose estimate is over the budget.
 * After the exchange, a bucket at or under the budget is added in memory. A bucket over the budget
 * is finished by [[LongHashCountSpill]] when spill is on. A table that still does not fit throws
 * [[ClosedKernelRefusal]] before it is allocated. The running partial is `O(distinct keys)`.
 * [[inputRowBytes]] charges every row about to be inserted as its own key, which overestimates
 * when partials share a key. It charges 8-byte keys, not the 4-byte keys
 * [[HashCount.inputRowBytes]] uses.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object LongHashCount extends HashCountCore:

  type Col = Int64Column
  protected def keyType: LogicalType = LogicalType.Int64
  protected def keyBytes: Long = 8L
  protected def empty: ColumnBatch = ColumnBatches.emptyLongCounts
  protected def keysAt(batch: ColumnBatch, ordinal: Int): Int64Column =
    ColumnHash.int64At(batch, ordinal)
  protected def partition(
      combined: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch] =
    HashExchange.partitionAllInt64(combined, keyOrdinal = 0, numPartitions, parallelism)
  protected def spill: HashCountSpillCore = LongHashCountSpill
  protected def afterCombine(): Unit = ()

  protected def countKeys(keys: Int64Column): ColumnBatch =
    val table = new Table(ColumnHash.tableSize(keys.length))
    if (ColumnHash.fullyPresent(keys)) then table.scanDense(keys)
    else table.scanSparse(keys)
    table.compact()

  protected def countAt(keys: Int64Column, ids: Array[Int], from: Int, until: Int): ColumnBatch =
    val table = new Table(ColumnHash.tableSize(until - from))
    if (ColumnHash.fullyPresent(keys)) then table.scanDenseSelected(keys, ids, from, until)
    else table.scanSparseSelected(keys, ids, from, until)
    table.compact()

  protected def addWeights(keys: Int64Column, weights: Int32Column): ColumnBatch =
    val table = new Table(ColumnHash.tableSize(keys.length))
    if (ColumnHash.fullyPresent(keys) && ColumnHash.fullyPresent(weights)) then
      table.scanWeights(keys, weights)
    else table.scanWeightsSparse(keys, weights)
    table.compact()

  /**
   * Count keys a caller supplies. No key column is read and no value is stored.
   *
   * `rows` is the estimate [[count]] charges for one morsel. A non-positive estimate publishes an
   * empty count batch and does not call `supply`. `supply` receives `add` and calls it once per
   * present key. A null key is the caller's to skip. This is not [[byKey]]: nothing here is a
   * published pair project.
   */
  private[scarlet] def partialKeys(rows: Int)(supply: (Long => Unit) => Unit): ColumnBatch =
    require(rows >= 0, s"row estimate must be >= 0, got $rows")
    if (rows == 0) then ColumnBatches.emptyLongCounts
    else
      refuse(rows.toLong)
      val table = borrow(rows)
      table.supplyKeys(supply)
      table.compact()

  /**
   * One table per thread for [[partialKeys]]. A later morsel clears occupied slots instead of
   * zeroing a new array. [[byKey]] still allocates. [[MorselScheduler]] drops the holder when a
   * pool task returns, and [[releaseWorkers]] drops the caller's.
   */
  private val locals: ThreadLocal[Table | Null] = new ThreadLocal[Table | Null]()

  private[columnar] def releaseWorkers(): Unit =
    locals.remove()

  private def borrow(rows: Int): Table =
    val need = ColumnHash.tableSize(rows)
    locals.get() match
      case current: Table if current.accepts(need) =>
        current.clear()
        current
      case _ =>
        val created = new Table(need)
        locals.set(created)
        created

  private final class Table(capacity: Int):
    private val mask: Int = capacity - 1
    private val limit: Int = capacity >>> 1
    private val keys: Array[Long] = new Array[Long](capacity)
    private val counts: Array[Int] = new Array[Int](capacity)
    private val state: Array[Byte] = new Array[Byte](capacity)
    private val slots: Array[Int] = new Array[Int](capacity)
    private var occupied: Int = 0

    def accepts(need: Int): Boolean = keys.length >= need

    /** Drops keys this batch inserted. The arrays stay, so the next batch does not zero them. */
    def clear(): Unit =
      var cursor = 0
      val rows = occupied
      while (cursor < rows) {
        state(slots(cursor)) = 0
        cursor += 1
      }
      occupied = 0

    def scanDense(keyColumn: Int64Column): Unit =
      val keyValues = keyColumn.values
      val rows = keyColumn.length
      var row = 0
      while (row < rows) {
        add(keyValues(row), 1)
        row += 1
      }

    def scanSparse(keyColumn: Int64Column): Unit =
      val keyValues = keyColumn.values
      val keyWords = keyColumn.validity.words
      val rows = keyColumn.length
      var row = 0
      while (row < rows) {
        if (Validity.isSet(keyWords, row)) then add(keyValues(row), 1)
        row += 1
      }

    def scanDenseSelected(
        keyColumn: Int64Column,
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
        keyColumn: Int64Column,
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

    def scanWeights(keyColumn: Int64Column, weightColumn: Int32Column): Unit =
      val keyValues = keyColumn.values
      val weightValues = weightColumn.values
      val rows = keyColumn.length
      var row = 0
      while (row < rows) {
        add(keyValues(row), weightValues(row))
        row += 1
      }

    def scanWeightsSparse(keyColumn: Int64Column, weightColumn: Int32Column): Unit =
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
      val outKeys = new Array[Long](rows)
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
        Vector(LogicalType.Int64, LogicalType.Int32),
        Vector(Int64Column.of(outKeys, present, rows), Int32Column.of(outCounts, present, rows)),
        rows,
      )

    /** Hands `add` to `supply`. The lambda stays inside [[Table]] so `add` stays private. */
    def supplyKeys(supply: (Long => Unit) => Unit): Unit =
      supply(key => add(key, 1))

    private def add(key: Long, weight: Int): Unit =
      val slot = locate(key)
      if (state(slot) == 0) then
        if (occupied >= limit) then
          throw new IllegalStateException(s"hash count table is full at $occupied groups")
        state(slot) = 1
        keys(slot) = key
        counts(slot) = weight
        slots(occupied) = slot
        occupied += 1
      else counts(slot) = counts(slot) + weight

    /** Probe with `Long.hashCode`, then keep two longs that share a hash code distinct. */
    private def locate(key: Long): Int =
      var slot = ColumnHash.mix(java.lang.Long.hashCode(key)) & mask
      while (state(slot) != 0 && keys(slot) != key) slot = (slot + 1) & mask
      slot
