package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import HashAggregate.Int32Aggs

/**
 * Row scans for [[HashAggregate]]: the dense and sparse loops that feed one `GroupTable` from
 * `(key, value)` columns, for sums and for min/max measures. Each scan takes the table and the
 * columns and leaves the table holding the groups seen; `HashAggregate` compacts it after.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object HashAggregateScans:

  private[scarlet] def scanSumLongDense(
      table: GroupTable,
      keys: Int32Column,
      values: Int64Column,
      remember: Boolean = false,
  ): Unit =
    table.addPresentSums(keys.values, values.values, keys.length, remember)

  private[scarlet] def scanSumLongSparse(
      table: GroupTable,
      keys: Int32Column,
      values: Int64Column,
  ): Unit =
    val keyValues = keys.values
    val keyWords = keys.validity.words
    val valueValues = values.values
    val valueWords = values.validity.words
    val rows = keys.length
    var row = 0
    while (row < rows) {
      if (Validity.isSet(keyWords, row)) then
        val slot = table.ensure(keyValues(row))
        if (Validity.isSet(valueWords, row)) then table.accumulate(slot, valueValues(row))
      row += 1
    }

  private[scarlet] def scanMeasureDense(
      table: GroupTable,
      keys: Int32Column,
      values: Int32Column,
  ): Unit =
    val keyValues = keys.values
    val valueValues = values.values
    val rows = keys.length
    var row = 0
    while (row < rows) {
      table.observe(table.ensure(keyValues(row)), valueValues(row))
      row += 1
    }

  private[scarlet] def scanMeasureDenseFiltered(
      table: GroupTable,
      keys: Int32Column,
      values: Int32Column,
      keep: ColumnKernel.Int32Predicate,
      map: ColumnKernel.Int32Map,
  ): Unit =
    val keyValues = keys.values
    val valueValues = values.values
    val rows = keys.length
    var row = 0
    while (row < rows) {
      val value = valueValues(row)
      if (keep(value)) then table.observe(table.ensure(keyValues(row)), map(value))
      row += 1
    }

  private[scarlet] def scanMeasureSparse(
      table: GroupTable,
      keys: Int32Column,
      values: Int32Column,
      filtered: Boolean,
      keep: ColumnKernel.Int32Predicate,
      map: ColumnKernel.Int32Map,
  ): Unit =
    val keyValues = keys.values
    val keyWords = keys.validity.words
    val valueValues = values.values
    val valueWords = values.validity.words
    val rows = keys.length
    var row = 0
    while (row < rows) {
      if (Validity.isSet(keyWords, row)) then
        val valuePresent = Validity.isSet(valueWords, row)
        if (filtered) then
          if (valuePresent) then
            val value = valueValues(row)
            if (keep(value)) then table.observe(table.ensure(keyValues(row)), map(value))
        else
          val slot = table.ensure(keyValues(row))
          if (valuePresent) then table.observe(slot, valueValues(row))
      row += 1
    }

  private[columnar] final class GroupTable(initialCapacity: Int, aggs: Int32Aggs):
    private var capacity: Int = initialCapacity
    private var mask: Int = initialCapacity - 1
    private var occupied: Int = 0
    private var limit: Int = initialCapacity >>> 1
    private var missing: Int = 0
    private var keys: Array[Int] = new Array[Int](initialCapacity)
    private var state: Array[Byte] = new Array[Byte](initialCapacity)
    private var sums: Array[Long] =
      if (aggs.sum) new Array[Long](initialCapacity) else Array.emptyLongArray
    private var counts: Array[Long] =
      if (aggs.count) new Array[Long](initialCapacity) else Array.emptyLongArray
    private var mins: Array[Int] =
      if (aggs.min) new Array[Int](initialCapacity) else Array.emptyIntArray
    private var maxs: Array[Int] =
      if (aggs.max) new Array[Int](initialCapacity) else Array.emptyIntArray
    private var seen: Array[Byte] = new Array[Byte](initialCapacity)
    private var slots: Array[Int] = new Array[Int](16)
    private var cachedKeys: Array[Int] = Array.emptyIntArray
    private var cachedSlots: Array[Int] = Array.emptyIntArray
    // Row count of the most recent dense key sequence. Zero after grow and release, which also
    // drop `cachedKeys` and `cachedSlots`.
    private var cachedRows: Int = 0
    private val hasSum: Boolean = aggs.sum
    private val hasCount: Boolean = aggs.count
    private val hasMin: Boolean = aggs.min
    private val hasMax: Boolean = aggs.max

    def currentCapacity: Int = capacity

    def addSum(key: Int, value: Long): Unit =
      accumulate(ensure(key), value)

    /**
     * Adds a present value for every row. A key that is already in the table updates its sum in
     * this loop. A new key goes through [[ensure]], which may grow the table. When `remember` is
     * set, the slots from this probe are kept. Only that most recent dense sequence is cached. A
     * later partial reuses the slots when its keys match.
     */
    def addPresentSums(
        keyValues: Array[Int],
        valueValues: Array[Long],
        rows: Int,
        remember: Boolean,
    ): Unit =
      if (
          remember && cachedRows > 0 && rows == cachedRows && sameKeys(cachedKeys, keyValues, rows)
        )
      then addCachedSums(valueValues, rows)
      else probePresentSums(keyValues, valueValues, rows, remember)

    private def addCachedSums(valueValues: Array[Long], rows: Int): Unit =
      assert(rows > 0, "cached sequence is empty")
      val sumSlots = sums
      val placed = cachedSlots
      val seenSlots = seen
      var row = 0
      while (row < rows) {
        val slot = placed(row)
        // The probe that filled the cache noticed this slot. compact drops a sum whose seen bit
        // is clear, so a slot that was not noticed must not reuse.
        assert(seenSlots(slot) != 0, "cached slot was not seen")
        sumSlots(slot) += valueValues(row)
        row += 1
      }

    private def probePresentSums(
        keyValues: Array[Int],
        valueValues: Array[Long],
        rows: Int,
        remember: Boolean,
    ): Unit =
      val placed = if (remember) new Array[Int](rows) else Array.emptyIntArray
      val started = capacity
      var keySlots = keys
      var occupiedState = state
      var sumSlots = sums
      var seenSlots = seen
      var probeMask = mask
      val trackSeen = missing != 0
      var stable = true
      var row = 0
      while (row < rows) {
        val key = keyValues(row)
        var slot = ColumnHash.mix(key) & probeMask
        while (occupiedState(slot) != 0 && keySlots(slot) != key)
          slot = (slot + 1) & probeMask
        if (occupiedState(slot) != 0) then
          sumSlots(slot) += valueValues(row)
          if (trackSeen && seenSlots(slot) == 0) then
            seenSlots(slot) = 1
            missing -= 1
          if (remember && stable) then placed(row) = slot
        else
          val inserted = ensure(key)
          accumulate(inserted, valueValues(row))
          if (capacity != started) then stable = false
          if (remember && stable) then placed(row) = inserted
          if (capacity != started) then
            keySlots = keys
            occupiedState = state
            sumSlots = sums
            seenSlots = seen
            probeMask = mask
        row += 1
      }
      if (remember && stable) then
        cachedKeys = Arrays.copyOf(keyValues, rows)
        cachedSlots = placed
        cachedRows = rows

    private def sameKeys(left: Array[Int], right: Array[Int], rows: Int): Boolean =
      Arrays.equals(left, 0, rows, right, 0, rows)

    def accumulate(slot: Int, value: Long): Unit =
      sums(slot) += value
      notice(slot)

    def ensure(key: Int): Int =
      val found = locate(key)
      if (state(found) != 0) then found
      else
        // A duplicate of a live key must not grow. Grow only when this key is absent and the
        // table is already at its load limit.
        val slot = slotForNew(key, found)
        state(slot) = 1
        keys(slot) = key
        missing += 1
        remember(slot)
        slot

    /**
     * `found` is empty. At the load limit, rehash before inserting so the probe still terminates.
     */
    private def slotForNew(key: Int, found: Int): Int =
      if (occupied < limit) then found
      else
        grow()
        locate(key)

    def observe(slot: Int, value: Int): Unit =
      if (seen(slot) == 0) then
        if (hasSum) then sums(slot) = value.toLong
        if (hasCount) then counts(slot) = 1L
        if (hasMin) then mins(slot) = value
        if (hasMax) then maxs(slot) = value
        notice(slot)
      else
        if (hasSum) then sums(slot) += value.toLong
        if (hasCount) then counts(slot) += 1L
        if (hasMin && value < mins(slot)) then mins(slot) = value
        if (hasMax && value > maxs(slot)) then maxs(slot) = value

    def compact(): ColumnBatch =
      val rows = occupied
      val outKeys = new Array[Int](rows)
      val outSums = if (hasSum) new Array[Long](rows) else Array.emptyLongArray
      val outCounts = if (hasCount) new Array[Long](rows) else Array.emptyLongArray
      val outMins = if (hasMin) new Array[Int](rows) else Array.emptyIntArray
      val outMaxs = if (hasMax) new Array[Int](rows) else Array.emptyIntArray
      val sharesValidity = hasSum || hasMin || hasMax
      val sparse = sharesValidity && missing != 0
      val words = if (sparse) Validity.allocate(rows) else Array.emptyLongArray
      var cursor = 0
      while (cursor < rows) {
        val slot = slots(cursor)
        outKeys(cursor) = keys(slot)
        if (seen(slot) != 0) then
          if (hasSum) then outSums(cursor) = sums(slot)
          if (hasCount) then outCounts(cursor) = counts(slot)
          if (hasMin) then outMins(cursor) = mins(slot)
          if (hasMax) then outMaxs(cursor) = maxs(slot)
          if (sparse) then Validity.setBit(words, cursor)
        cursor += 1
      }
      val keyColumn = Int32Column.of(outKeys, Validity.allValid(rows), rows)
      val valueValidity =
        if (sparse) Validity.fromWords(words, rows) else Validity.allValid(rows)
      // An unseen count stays 0 because `outCounts` is zero-filled.
      // Sum, min, and max share `valueValidity`. A published bitmap is not mutated.
      val measures = Vector(
        Option.when(hasSum) {
          LogicalType.Int64 -> (Int64Column.of(outSums, valueValidity, rows): Column)
        },
        Option.when(hasCount) {
          LogicalType.Int64 -> (Int64Column.of(outCounts, Validity.allValid(rows), rows): Column)
        },
        Option.when(hasMin) {
          LogicalType.Int32 -> (Int32Column.of(outMins, valueValidity, rows): Column)
        },
        Option.when(hasMax) {
          LogicalType.Int32 -> (Int32Column.of(outMaxs, valueValidity, rows): Column)
        },
      ).flatten
      new ColumnBatch(
        LogicalType.Int32 +: measures.map(_._1),
        keyColumn +: measures.map(_._2),
        rows,
      )

    /**
     * Drops every group this morsel inserted. Walking `slots` leaves the rest of the arrays alone.
     * `compact` publishes count, min, and max once a slot is seen, and the sum scan marks a slot
     * seen without rewriting those measures, so a reused slot must not keep them. Only the sum
     * table is reused today.
     */
    def release(): Unit =
      var cursor = 0
      val rows = occupied
      while (cursor < rows) {
        val slot = slots(cursor)
        state(slot) = 0
        seen(slot) = 0
        if (hasSum) then sums(slot) = 0L
        if (hasCount) then counts(slot) = 0L
        if (hasMin) then mins(slot) = 0
        if (hasMax) then maxs(slot) = 0
        cursor += 1
      }
      occupied = 0
      missing = 0
      dropCachedSequence()

    private def dropCachedSequence(): Unit =
      cachedKeys = Array.emptyIntArray
      cachedSlots = Array.emptyIntArray
      cachedRows = 0

    private def notice(slot: Int): Unit =
      if (seen(slot) == 0) then
        seen(slot) = 1
        missing -= 1

    /** Doubles the table and reinserts `slots(0 until occupied)`, preserving first-seen order. */
    private def grow(): Unit =
      dropCachedSequence()
      if (capacity >= ColumnHash.MaxCapacity) then
        throw new IllegalStateException(
          s"hash aggregate table is already at capacity $capacity",
        )
      val oldKeys = keys
      val oldSums = sums
      val oldCounts = counts
      val oldMins = mins
      val oldMaxs = maxs
      val oldSeen = seen
      val live = occupied
      capacity = capacity << 1
      mask = capacity - 1
      limit = capacity >>> 1
      keys = new Array[Int](capacity)
      state = new Array[Byte](capacity)
      sums = if (hasSum) new Array[Long](capacity) else Array.emptyLongArray
      counts = if (hasCount) new Array[Long](capacity) else Array.emptyLongArray
      mins = if (hasMin) new Array[Int](capacity) else Array.emptyIntArray
      maxs = if (hasMax) new Array[Int](capacity) else Array.emptyIntArray
      seen = new Array[Byte](capacity)
      occupied = 0
      var cursor = 0
      while (cursor < live) {
        val oldSlot = slots(cursor)
        val placed = locate(oldKeys(oldSlot))
        state(placed) = 1
        keys(placed) = oldKeys(oldSlot)
        if (hasSum) then sums(placed) = oldSums(oldSlot)
        if (hasCount) then counts(placed) = oldCounts(oldSlot)
        if (hasMin) then mins(placed) = oldMins(oldSlot)
        if (hasMax) then maxs(placed) = oldMaxs(oldSlot)
        seen(placed) = oldSeen(oldSlot)
        slots(cursor) = placed
        occupied += 1
        cursor += 1
      }

    private def locate(key: Int): Int =
      var slot = ColumnHash.mix(key) & mask
      while (state(slot) != 0 && keys(slot) != key) slot = (slot + 1) & mask
      slot

    private def remember(slot: Int): Unit =
      if (occupied == slots.length) then
        val grown = slots.length << 1
        if (grown <= 0) then
          throw new IllegalStateException(s"group list is already at ${slots.length}")
        slots = Arrays.copyOf(slots, grown)
      slots(occupied) = slot
      occupied += 1
