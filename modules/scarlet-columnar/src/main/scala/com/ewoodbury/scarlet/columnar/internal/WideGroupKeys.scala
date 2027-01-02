package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{MemoryScope, Reservation}

import DistinctKernel.LongSet

/**
 * The per-key group table of [[WideGroup]]: probing, sorted-runs and distinct-count folds over one
 * int or long key, emitting through [[WideGroup.laid]]. Moved verbatim from `WideGroup`; the alias
 * `WideGroup.Keys` keeps existing call sites unchanged.
 */
private[scarlet] object WideGroupKeys:

  private inline val SampleMix = 0xd6e8feb86659fd93L

  /**
   * Bytes of the key array in the group table that last sized itself, and that table's slot count.
   * A dense window stores no key array, so the byte count stays 0 while `lastKeyCapacity` is still
   * the window main would have filled with eight bytes per slot.
   */
  private val notedKeyBytes = new java.util.concurrent.atomic.AtomicLong
  private val notedKeyCap = new java.util.concurrent.atomic.AtomicInteger

  private[columnar] def lastKeyArrayBytes: Long = notedKeyBytes.get

  private[columnar] def lastKeyCapacity: Int = notedKeyCap.get

  private def noteKeyBytes(bytes: Long, capacity: Int): Unit =
    notedKeyBytes.set(bytes)
    notedKeyCap.set(capacity)

  /**
   * One int or long key with its measures. A stride-64 sample picks a direct window when the span
   * is under `rows + 64` and 2^21; otherwise the probing table is pre-sized from the sample.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[scarlet] final class Keys(
      intKey: Boolean,
      measureKinds: Vector[ColumnKind],
      keepPresent: Boolean,
      temporalKey: Option[ColumnKind] = None,
      minOnly: Boolean = false,
      keepNullKeys: Boolean = true,
  ) extends NarrowPipeline.RowSink:
    def this(intKey: Boolean, measureKind: ColumnKind) =
      this(intKey, Vector(measureKind), false, None, minOnly = false, keepNullKeys = true)

    /** The null group's slot, or -1 when this table drops null keys (the codes-as-keys fold). */
    private def nullSlotOrDrop(): Int = if (keepNullKeys) then nullSlotOf() else -1
    private val sides = measureKinds.map(new Measures(_, keepPresent, minOnly))
    private val held = new Reservation(MemoryScope.current)

    /** Keeps only the aggregates `picks` names, per side. */
    private[scarlet] def keepRequestedSums(
        picks: Vector[(Int, Int)],
        countOnly: Boolean = false,
    ): Unit =
      sides.zipWithIndex.foreach { (side, index) =>
        WideGroup.applyWants(side, index, picks)
        if (countOnly) then side.onlyCount()
      }
    private val measures = sides.headOption.getOrElse(
      throw new IllegalArgumentException("Keys requires at least one measure"),
    )
    private var cap = 16
    private var mask = 15
    private var limit = 11
    private var keys = new Array[Long](cap)
    private var used = new Array[Boolean](cap)
    private var nullSlot = -1
    private var size = 0
    private var dense = false
    private var base = 0L
    /* Low bits that all dense keys share, as the keys of one hash partition do. They take no
     * slots. */
    private var shared = 0
    private var lastKey = 0L
    private var lastSlot = -1
    private var grows = 0
    private var hasDistinct = false
    private var distinctSets = new Array[LongSet](0)
    private var distinctCounts = Array.emptyLongArray
    private var contiguous = false

    /**
     * The bytes this table holds at the current capacity: keys, marks, distinct sets, measures.
     */
    private def tableBytes: Long =
      keys.length * 8L + used.length.toLong + distinctSets.length * 4L +
        distinctCounts.length * 8L + sides.map(_.tableBytes).sum

    /** Charges the account for the table at its current capacity, replacing any prior charge. */
    private def noteHeld(): Unit = held.set(tableBytes)

    /** Gives the table's charge back; safe to call more than once. */
    def close(): Unit = held.set(0L)

    /** Each batch, one measure column after another; `ordinals(i)` feeds accumulator `i`. */
    def absorb(batches: Seq[ColumnBatch], key: Int, ordinals: Vector[Int]): Unit =
      window(batches.map(batch => (WideGroup.columnAt(batch, key), 0, batch.length)))
      var slots = Array.emptyIntArray
      batches.foreach { batch =>
        val rows = batch.length
        if slots.length < rows then slots = new Array[Int](rows)
        val found = slots
        val before = grows
        find(WideGroup.columnAt(batch, key), found, rows)
        // A grow moved the slots found before it. Every key is in the table now, so none grows.
        if grows != before then find(WideGroup.columnAt(batch, key), found, rows)
        val tally = new SlotTally(found, rows, cap)
        sides
          .lazyZip(ordinals)
          .foreach((side, ordinal) => side.takeFound(batch, ordinal, found, tally))
      }

    /** The slot of every row's key. One short loop per width compiles early in a first run. */
    private def find(column: Column, slots: Array[Int], rows: Int): Unit =
      val present =
        if Validity.livePresent(column.validity, rows) then Array.emptyLongArray
        else column.validity.words
      column match
        case c: Int32Column => findInts(c.values, present, slots, rows)
        case c: DateColumn => findInts(c.values, present, slots, rows)
        case c: Int64Column => findLongs(c.values, present, slots, rows)
        case c: TimestampColumn => findLongs(c.values, present, slots, rows)
        case c: TimeColumn => findLongs(c.values, present, slots, rows)
        case other => throw new IllegalStateException(s"key ${other.logicalType}")

    /** An empty `present` means that no key is null. */
    private def findInts(
        keys: Array[Int],
        present: Array[Long],
        slots: Array[Int],
        rows: Int,
    ): Unit =
      var row = 0
      while row < rows do
        slots(row) =
          if present.length == 0 || Validity.isSet(present, row) then slotOf(keys(row).toLong)
          else nullSlotOrDrop()
        row += 1

    private def findLongs(
        keys: Array[Long],
        present: Array[Long],
        slots: Array[Int],
        rows: Int,
    ): Unit =
      var row = 0
      while row < rows do
        slots(row) =
          if present.length == 0 || Validity.isSet(present, row) then slotOf(keys(row))
          else nullSlotOrDrop()
        row += 1

    /**
     * One numeric measure and a numeric distinct count in one slot pass. A null distinct value is
     * not added, and every group keeps its exact distinct count. Null keys fold into the null
     * slot; the sorted-runs path only runs when no batch carries a null key.
     */
    def absorbWithDistinct(
        batches: Seq[ColumnBatch],
        key: Int,
        ordinals: Vector[Int],
        distinct: Int,
        distinctKind: ColumnKind,
    ): Unit =
      hasDistinct = true
      val distinctInt = distinctKind == ColumnKind.Int32 || distinctKind == ColumnKind.Date
      val ordinal = ordinals.headOption.getOrElse(
        throw new IllegalArgumentException("a distinct table needs one measure"),
      )
      val sorted =
        minOnly && !intKey && !distinctInt &&
          batches.forall(batch =>
            Validity.livePresent(WideGroup.columnAt(batch, key).validity, batch.length),
          ) &&
          batches.headOption.exists(batch => longMeasure(WideGroup.columnAt(batch, ordinal))) &&
          absorbSortedLongMin(batches, key, ordinal, distinct)
      if !sorted then
        window(batches.map(batch => (WideGroup.columnAt(batch, key), 0, batch.length)))
        distinctSets = new Array[LongSet](cap)
        batches.foreach { batch =>
          val keyWords = WideGroup.columnAt(batch, key).validity.words
          val distinctColumn = WideGroup.columnAt(batch, distinct)
          val distinctWords = distinctColumn.validity.words
          if intKey then
            val keyValues = WideGroup.intColumn(batch, key).values
            if distinctInt then
              val values = distinctInts(distinctColumn, distinct)
              pass(batch, ordinal, keyWords, distinctWords)(r => keyValues(r).toLong)(r =>
                values(r).toLong,
              )
            else
              val values = distinctLongs(distinctColumn, distinct)
              pass(batch, ordinal, keyWords, distinctWords)(r => keyValues(r).toLong)(
                values(_),
              )
          else
            val keyValues = WideGroup.longColumn(batch, key).values
            if distinctInt then
              val values = distinctInts(distinctColumn, distinct)
              pass(batch, ordinal, keyWords, distinctWords)(keyValues(_))(r => values(r).toLong)
            else
              val values = distinctLongs(distinctColumn, distinct)
              if longMeasure(WideGroup.columnAt(batch, ordinal)) then
                absorbLongDistinct(
                  batch,
                  ordinal,
                  keyValues,
                  keyWords,
                  values,
                  distinctWords,
                )
              else pass(batch, ordinal, keyWords, distinctWords)(keyValues(_))(values(_))
        }

    /** Number of non-null key runs when keys never decrease, or -1 when they do. */
    private def sortedRuns(batches: Seq[ColumnBatch], key: Int): Int =
      var last = 0L
      var have = false
      var runs = 0
      var sorted = true
      val iterator = batches.iterator
      while iterator.hasNext && sorted do
        val batch = iterator.next()
        val column = WideGroup.longColumn(batch, key)
        val values = column.values
        val words = column.validity.words
        val rows = batch.length
        val all = Validity.livePresent(column.validity, rows)
        var row = 0
        while row < rows && sorted do
          if all || Validity.isSet(words, row) then
            val value = values(row)
            if !have then
              have = true
              last = value
              runs += 1
            else if value < last then sorted = false
            else if value != last then
              last = value
              runs += 1
          row += 1
      if sorted then runs else -1

    /**
     * Min-only long key, measure, and distinct count when keys never decrease: each group is one
     * run, so slots append in order and a generation-stamped small set counts each run's distinct
     * values.
     */
    private def absorbSortedLongMin(
        batches: Seq[ColumnBatch],
        key: Int,
        ordinal: Int,
        distinct: Int,
    ): Boolean =
      val runs = sortedRuns(batches, key)
      if runs < 0 then false
      else
        val next = ColumnHash.nextPowerOfTwo(math.max(16, runs))
        sides.foreach(_.resizeTo(next))
        cap = next
        keys = new Array[Long](next)
        noteKeyBytes(next.toLong * 8L, next)
        used = new Array[Boolean](next)
        nullSlot = -1
        distinctCounts = new Array[Long](next)
        contiguous = true
        if runs > 0 then noteHeld()
        var setKeys = new Array[Long](8)
        var setStamps = new Array[Int](8)
        var setMask = 7
        var setThreshold = 4
        var setSize = 0
        var setHasZero = false
        var lastDistinct = 0L
        var stamp = 0
        var slot = -1
        var activeKey = 0L
        var active = false
        var runCount = 0L
        var runSeen = false
        var runMin = 0L
        batches.foreach { batch =>
          val keyColumn = WideGroup.longColumn(batch, key)
          val keyValues = keyColumn.values
          val keyWords = keyColumn.validity.words
          val distinctColumn = WideGroup.columnAt(batch, distinct)
          val distinctValues = distinctLongs(distinctColumn, distinct)
          val distinctWords = distinctColumn.validity.words
          val measured = WideGroup.longColumn(batch, ordinal)
          val measureValues = measured.values
          val measureWords = measured.validity.words
          val rows = batch.length
          val keyAll = Validity.livePresent(keyColumn.validity, rows)
          val distinctAll = Validity.livePresent(distinctColumn.validity, rows)
          val measureAll = Validity.livePresent(measured.validity, rows)
          var row = 0
          while row < rows do
            if keyAll || Validity.isSet(keyWords, row) then
              val key = keyValues(row)
              if !active || key != activeKey then
                if active then
                  measures.addMin(slot, runCount, runMin, runSeen)
                  distinctCounts(slot) = setSize.toLong
                active = true
                activeKey = key
                slot += 1
                keys(slot) = key
                used(slot) = true
                size += 1
                runCount = 0L
                runSeen = false
                runMin = 0L
                if stamp == Int.MaxValue then
                  java.util.Arrays.fill(setStamps, 0)
                  stamp = 1
                else stamp += 1
                setSize = 0
                setHasZero = false
                lastDistinct = 0L
              runCount += 1L
              if measureAll || Validity.isSet(measureWords, row) then
                val value = measureValues(row)
                if !runSeen then
                  runSeen = true
                  runMin = value
                else if value < runMin then runMin = value
              if distinctAll || Validity.isSet(distinctWords, row) then
                val value = distinctValues(row)
                if value == 0L then
                  if !setHasZero then
                    setHasZero = true
                    setSize += 1
                else if value != lastDistinct then
                  var mask = setMask
                  var at = ColumnHash.mixLong(value) & mask
                  while setStamps(at) == stamp && setKeys(at) != value do at = (at + 1) & mask
                  if setStamps(at) != stamp then
                    if setSize >= setThreshold then
                      val oldKeys = setKeys
                      val oldStamps = setStamps
                      val width = oldKeys.length * 2
                      setKeys = new Array[Long](width)
                      setStamps = new Array[Int](width)
                      setMask = width - 1
                      setThreshold = width / 2
                      mask = setMask
                      var old = 0
                      while old < oldKeys.length do
                        if oldStamps(old) == stamp then
                          val held = oldKeys(old)
                          var grown = ColumnHash.mixLong(held) & mask
                          while setStamps(grown) == stamp do grown = (grown + 1) & mask
                          setStamps(grown) = stamp
                          setKeys(grown) = held
                        old += 1
                      at = ColumnHash.mixLong(value) & mask
                      while setStamps(at) == stamp && setKeys(at) != value do at = (at + 1) & mask
                    setStamps(at) = stamp
                    setKeys(at) = value
                    setSize += 1
                  lastDistinct = value
            row += 1
        }
        if active then
          measures.addMin(slot, runCount, runMin, runSeen)
          distinctCounts(slot) = setSize.toLong
        true

    /**
     * Long key, long measure, long distinct. Same notes as [[pass]], without the batch closure.
     */
    private def absorbLongDistinct(
        batch: ColumnBatch,
        ordinal: Int,
        keyValues: Array[Long],
        keyWords: Array[Long],
        distinctValues: Array[Long],
        distinctWords: Array[Long],
    ): Unit =
      val measured = WideGroup.longColumn(batch, ordinal)
      val measureValues = measured.values
      val measureWords = measured.validity.words
      val rows = batch.length
      // The run-based branch assumes a present key on every row; null keys take the general path.
      if minOnly && Validity.livePresent(keyWords, rows) then
        var row = 0
        var activeKey = 0L
        var activeSlot = -1
        var runCount = 0L
        var runSeen = false
        var runMin = 0L
        var runSet = distinctSets(0)
        while row < rows do
          if Validity.isSet(keyWords, row) then
            val key = keyValues(row)
            if activeSlot < 0 || key != activeKey then
              if activeSlot >= 0 then measures.addMin(activeSlot, runCount, runMin, runSeen)
              activeKey = key
              activeSlot = slotOf(key)
              runCount = 0L
              runSeen = false
              runMin = 0L
              runSet = distinctSets(activeSlot)
            runCount += 1L
            if Validity.isSet(measureWords, row) then
              val value = measureValues(row)
              if !runSeen then
                runSeen = true
                runMin = value
              else if value < runMin then runMin = value
            if Validity.isSet(distinctWords, row) then
              if runSet == null then
                addDistinct(activeSlot, distinctValues(row))
                runSet = distinctSets(activeSlot)
              else
                val _ = runSet.add(distinctValues(row))
          row += 1
        if activeSlot >= 0 then measures.addMin(activeSlot, runCount, runMin, runSeen)
      else
        var row = 0
        while row < rows do
          val slot =
            if Validity.isSet(keyWords, row) then slotOf(keyValues(row)) else nullSlotOrDrop()
          if slot >= 0 then
            if Validity.isSet(distinctWords, row) then addDistinct(slot, distinctValues(row))
            measures.countLong(slot, measureValues(row), Validity.isSet(measureWords, row))
          row += 1

    private def longMeasure(column: Column): Boolean = column match
      case _: Int64Column | _: TimestampColumn | _: TimeColumn => true
      case _ => false

    private inline def pass(
        batch: ColumnBatch,
        ordinal: Int,
        keyWords: Array[Long],
        distinctWords: Array[Long],
    )(inline keyAt: Int => Long)(inline distinctAt: Int => Long): Unit =
      measures.rows(batch, ordinal) { row =>
        val slot = if Validity.isSet(keyWords, row) then slotOf(keyAt(row)) else nullSlotOrDrop()
        if Validity.isSet(distinctWords, row) then addDistinct(slot, distinctAt(row))
        slot
      }

    private def distinctInts(column: Column, ordinal: Int): Array[Int] = column match
      case found: Int32Column => found.values
      case found: DateColumn => found.values
      case other =>
        throw new IllegalStateException(
          s"column $ordinal is ${other.logicalType}, expected an int or date distinct",
        )

    private def distinctLongs(column: Column, ordinal: Int): Array[Long] = column match
      case found: Int64Column => found.values
      case found: TimestampColumn => found.values
      case found: TimeColumn => found.values
      case other =>
        throw new IllegalStateException(
          s"column $ordinal is ${other.logicalType}, expected a long distinct",
        )

    private def addDistinct(slot: Int, value: Long): Unit =
      var set = distinctSets(slot)
      if set == null then
        // Per-group distinct counts are small. A 32-slot table made one empty array per group.
        set = new LongSet(8)
        distinctSets(slot) = set
      val _ = set.add(value)

    /** Key, then the columns [[laid]] writes, then the distinct count when one is attached. */
    def emit(picks: Vector[(Int, Int)] = Vector.empty): ColumnBatch =
      val _ = WideGroup.emits.incrementAndGet()
      val rows = size
      val slots = if contiguous then Array.emptyIntArray else WideGroup.liveSlots(used, rows)
      val wide =
        if contiguous then java.util.Arrays.copyOf(keys, rows)
        else if dense then denseKeys(slots, rows)
        else Picked.of(slots, keys)
      val narrow = if (intKey) then new Array[Int](rows) else Array.emptyIntArray
      var at = 0
      while (intKey && at < rows) {
        narrow(at) = wide(at).toInt
        at += 1
      }
      // The sorted-runs table is contiguous and never carries a null slot; the probing table
      // marks the null slot absent in the emitted key column.
      val presentKeys =
        if (contiguous || nullSlot < 0) then Validity.allValid(rows)
        else Validity.pack(rows, row => slots(row) != nullSlot)
      val keyColumn: Column = temporalKey match
        case Some(ColumnKind.Date) => DateColumn.of(narrow, presentKeys, rows)
        case Some(ColumnKind.Timestamp) => TimestampColumn.of(wide, presentKeys, rows)
        case Some(ColumnKind.Time) => TimeColumn.of(wide, presentKeys, rows)
        case _ if intKey => Int32Column.of(narrow, presentKeys, rows)
        case _ => Int64Column.of(wide, presentKeys, rows)
      val base =
        if contiguous then WideGroup.laidPrefix(Vector(keyColumn), sides, rows, picks)
        else WideGroup.laid(Vector(keyColumn), sides, slots, picks)
      if !hasDistinct then base
      else
        val counts =
          if distinctCounts.nonEmpty then java.util.Arrays.copyOf(distinctCounts, rows)
          else if contiguous then
            val out = new Array[Long](rows)
            var index = 0
            while (index < rows) {
              val set = distinctSets(index)
              out(index) = if set == null then 0L else set.count
              index += 1
            }
            out
          else
            val out = new Array[Long](rows)
            var index = 0
            while (index < rows) {
              val set = distinctSets(slots(index))
              out(index) = if set == null then 0L else set.count
              index += 1
            }
            out
        val distinctColumn = Int64Column.of(counts, Validity.allValid(rows), rows)
        new ColumnBatch(
          base.schema :+ distinctColumn.logicalType,
          base.columns :+ distinctColumn,
          rows,
        )

    /** A narrow-pass survivor: a null key folds into the null group; a null value only counts. */
    def add(key: Long, keyPresent: Boolean, value: Long, valuePresent: Boolean): Unit =
      val slot = if (keyPresent) then slotOf(key) else nullSlotOrDrop()
      if (slot >= 0) then
        measures.count(slot)
        if (valuePresent) then measures.noteBits(slot, value)

    def keyColumn(column: Column, from: Int, until: Int): Unit = window(Seq((column, from, until)))

    /** Folds `other`'s groups into this table. Int and long measures only. */
    def merge(other: Keys): Keys =
      require(sides.size == 1 && other.sides.size == 1, "only one-measure tables merge")
      var index = 0
      while (index < other.cap) {
        if (other.used(index)) then
          if (!keepNullKeys && index == other.nullSlot) then ()
          else
            val target =
              if (index == other.nullSlot) then nullSlotOf()
              else slotOf(other.keyAt(index))
            measures.merge(other.measures, index, target)
        index += 1
      }
      if other.size > 0 then noteHeld()
      this
    private def window(spans: Seq[(Column, Int, Int)]): Unit =
      var low = Long.MaxValue
      var high = Long.MinValue
      var rows = 0
      var sampled = 0
      val sample = new LongSet(64)
      val iterator = spans.iterator
      while iterator.hasNext do
        val (column, from, until) = iterator.next()
        // Sample 64-row blocks so clustered keys see their duplicates.
        var block = from
        while block < until do
          val end = math.min(until, block + 64); var row = block
          while row < end do
            if column.isValid(row) then
              val value = column match
                case c: Int32Column => c.values(row).toLong
                case c: Int64Column => c.values(row)
                case c: DateColumn => c.values(row).toLong
                case c: TimestampColumn => c.values(row)
                case c: TimeColumn => c.values(row)
                case other => throw new IllegalStateException(s"key ${other.logicalType}")
              low = math.min(low, value); high = math.max(high, value)
              // Finished groups come in the order of the sample's own hash. Without the turn
              // they would all probe the same few slots.
              val _ = sample.add(java.lang.Long.rotateLeft(value * SampleMix, 32)); sampled += 1
            row += 1
          block += 4096
        rows += until - from
      // A sampled span can miss an extreme the stride skipped, and one out-of-window key then
      // flips the whole table to probing. When the sample looks dense, rescan exactly once:
      // a sequential min/max pass is far cheaper than probing every later row.
      val exact =
        if (
            low <= high && high - low >= 0L &&
            high - low < math.min(rows.toLong + 64L, 1L << 21)
          )
        then KeySpan.of(spans, low)
        else KeySpan(low, high, 0L)
      val (exactLow, exactHigh) = (exact.low, exact.high)
      val span = exactHigh - exactLow
      val denseFit = exactLow <= exactHigh && span >= 0L &&
        span < math.min(rows.toLong + 64L, 1L << 21)
      val next =
        if denseFit then
          shared = exact.sharedBits
          val slots = span >>> shared
          math.max(16, Integer.highestOneBit((slots + slots / 4L + 16L).toInt) << 1)
        else if sampled > 0 && rows > 0 then
          val estimate = math.ceil(sample.count.toDouble * rows.toDouble / sampled.toDouble)
          val need = math.min(1L << 22, math.max(16L, (estimate * 10.0 / 7.0).toLong))
          math.max(cap, ColumnHash.nextPowerOfTwo(need.toInt))
        else cap
      if denseFit || next > cap then
        lastSlot = -1
        sides.foreach(_.reindex(Array.fill(cap)(-1), cap, next))
        cap = next
        mask = cap - 1
        limit = cap * 7 / 10
        // A dense slot's key is `base` plus the slot rotated by the shared low bits. Storing it
        // again is eight bytes per slot that the window can rebuild.
        keys = if denseFit then Array.emptyLongArray else new Array[Long](cap)
        used = new Array[Boolean](cap)
        nullSlot = -1
        base = if denseFit then exactLow - ((cap - (span >>> shared)) / 2L << shared) else 0L
        dense = denseFit
      noteKeyBytes(if dense then 0L else keys.length.toLong * 8L, cap)
      if rows > 0 then noteHeld()

    private def slotOf(key: Long): Int =
      if (lastSlot >= 0 && key == lastKey) then lastSlot
      else
        val found =
          // A key with other low bits is out of range too.
          val offset = java.lang.Long.rotateRight(key - base, shared)
          if (dense && (offset < 0L || offset >= cap)) then
            grow()
            if (size >= limit) then grow()
            place(key)
          else if (dense) then
            val at = offset.toInt
            if (!used(at)) then
              used(at) = true
              size += 1
            at
          else
            if (size >= limit) then grow()
            place(key)
        lastKey = key
        lastSlot = found
        found

    private def place(key: Long): Int =
      var index = ColumnHash.mixLong(key) & mask
      // Two probes per iteration. The first empty or equal slot is still the one returned. The
      // null slot stores 0L but is never a match for a real key, including a real 0.
      val ns = nullSlot
      while (used(index) && (index == ns || keys(index) != key)) {
        val next = (index + 1) & mask
        if (!used(next) || (next != ns && keys(next) == key)) then index = next
        else index = (index + 2) & mask
      }
      if (!used(index)) then
        used(index) = true
        keys(index) = key
        size += 1
      index

    /** The key stored at `index`. A dense window rebuilds it from the slot. */
    private def keyAt(index: Int): Long =
      if dense then base + java.lang.Long.rotateLeft(index.toLong, shared) else keys(index)

    /** Keys of the live dense slots, in `slots` order. */
    private def denseKeys(slots: Array[Int], rows: Int): Array[Long] =
      val out = new Array[Long](rows)
      var index = 0
      while index < rows do
        out(index) = keyAt(slots(index))
        index += 1
      out

    private def grow(): Unit =
      grows += 1
      lastSlot = -1
      // Leaving the window: write the keys out once, then probe like any other table.
      if dense then
        val filled = new Array[Long](cap)
        var index = 0
        while index < cap do
          if used(index) then filled(index) = keyAt(index)
          index += 1
        keys = filled
        dense = false
      val oldCap = cap
      val oldKeys = keys
      val oldUsed = used
      val oldNullSlot = nullSlot
      val oldDistinct = distinctSets
      val mapping = new Array[Int](oldCap)
      Arrays.fill(mapping, -1)
      cap *= 2
      mask = cap - 1
      limit = cap * 7 / 10
      keys = new Array[Long](cap)
      used = new Array[Boolean](cap)
      nullSlot = -1
      if hasDistinct then distinctSets = new Array[LongSet](cap)
      size = 0
      var row = 0
      while (row < oldCap) {
        if (oldUsed(row)) then
          val mapped =
            if (row == oldNullSlot) then
              // The null slot carries no key value, so it must not probe by hash: a real 0
              // key would match its stored 0L. Take the first free slot instead.
              var free = 0
              while (used(free)) free += 1
              used(free) = true
              keys(free) = 0L
              size += 1
              nullSlot = free
              free
            else place(oldKeys(row))
          mapping(row) = mapped
          if hasDistinct && oldDistinct(row) != null then distinctSets(mapped) = oldDistinct(row)
        row += 1
      }
      sides.foreach(_.reindex(mapping, oldCap, cap))
      noteKeyBytes(keys.length.toLong * 8L, cap)
      noteHeld()

    /** The one slot for null keys, allocated on first use. Dense windows give way to probing. */
    private def nullSlotOf(): Int =
      if (nullSlot >= 0) then nullSlot
      else
        if (dense) then grow()
        if (size >= limit) then grow()
        var index = 0
        while (used(index)) index += 1
        used(index) = true
        keys(index) = 0L
        size += 1
        lastSlot = -1
        nullSlot = index
        index
