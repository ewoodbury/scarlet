package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import com.ewoodbury.scarlet.core.internal.{MemoryScope, Reservation}

/**
 * Inner hash join of `Int64` keys and `Int64` values.
 *
 * The table is the int shuffle-hash shape: open addressing on the key, flat key and value arrays,
 * and a chain so duplicate keys emit the full cartesian product. [[innerInt64]] builds the left
 * side and probes the right. It writes `(key, left, right)`. Within a probe row the build chain is
 * newest-first. That walk is a kernel detail, not a public contract.
 *
 * A null key is not inserted and is not probed, so a stored `0` does not match key `0`. A clear
 * value bit is copied. A clear validity bit is a null value, not an absence bit, and the matched
 * row is kept. This kernel does not read the spill budget. [[LongHashJoinSpill]] spills an
 * over-budget shuffle bucket and probes each piece with [[innerInt64]]. A piece that is still over
 * the budget throws there, before this kernel allocates. The probe writes matches directly. Output
 * columns keep the grown capacity and `length` is the match count.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object LongHashJoin:

  def innerInt64(build: HashJoin.JoinSide, probe: HashJoin.JoinSide): ColumnBatch =
    val buildKeys = ColumnHash.int64At(build.batch, build.key)
    val buildValues = ColumnHash.int64At(build.batch, build.value)
    val probeKeys = ColumnHash.int64At(probe.batch, probe.key)
    val probeValues = ColumnHash.int64At(probe.batch, probe.value)
    require(buildKeys.length == buildValues.length, "build key and value columns differ in length")
    require(probeKeys.length == probeValues.length, "probe key and value columns differ in length")
    if (buildKeys.length == 0 || probeKeys.length == 0) then ColumnBatches.emptyLongJoin
    else indexed(buildKeys).write(buildValues, probeKeys, probeValues)

  /**
   * Build and probe row indices of an inner join on int64 keys. The build side is hashed and the
   * probe side is scanned once; output pairs `(build row, probe row)` are in probe order, and the
   * build chain is newest-first within a probe row. A null key never matches. This is the indexed
   * join used by [[WideJoin]]; it writes no key column and no value validity bitmap.
   */
  private[columnar] def innerIndices(
      buildKeys: Int64Column,
      probeKeys: Int64Column,
  ): (Array[Int], Array[Int], Int) =
    if (buildKeys.length == 0 || probeKeys.length == 0) then
      (Array.emptyIntArray, Array.emptyIntArray, 0)
    else indexed(buildKeys).writeIndices(probeKeys)

  /**
   * Retained bytes of the open build table for `rows` live build rows. Each row keeps an 8-byte
   * key, an 8-byte value, and one byte for the validity bitmaps. Each slot keeps an 8-byte key and
   * a 4-byte head; a slot is free when its head is -1. Each row also keeps a 4-byte chain link.
   * The validity charge is whole bytes, which rounds those bitsets up, and a fixed allowance
   * covers the array headers and alignment. This is the build table only. [[innerInt64]] does not
   * compare it. [[LongHashJoinSpill]] does, before a piece is probed.
   */
  private[scarlet] def retainedBuildBytes(rows: Int): Long =
    val slots = ColumnHash.tableSize(rows).toLong
    val rowBytes = 8L + 8L + 1L
    val slotBytes = 8L + 4L
    val chainBytes = 4L
    val headers = 256L
    rows.toLong * rowBytes + slots * slotBytes + rows.toLong * chainBytes + headers

  private def indexed(
      buildKeys: Int64Column,
      held: Reservation = new Reservation(None),
  ): BuildTable =
    val table = new BuildTable(buildKeys, held)
    table.insert()
    table

  /** A build table hashed once and probed from many probe batches, as a broadcast join does. */
  final class BuildOnce private[scarlet] (private val table: BuildTable):
    /** Whether no two build rows have one key. */
    def unique: Boolean = table.unique

    /** The most build rows that have one key. */
    def most: Int = table.most

    /** How many build rows each row of `probeKeys` matches. */
    def counts(probeKeys: Int64Column): Array[Int] = table.counts(probeKeys)

    def writeIndices(probeKeys: Int64Column): (Array[Int], Array[Int], Int) =
      if (probeKeys.length == 0) then (Array.emptyIntArray, Array.emptyIntArray, 0)
      else table.writeIndices(probeKeys)

    /**
     * Probes one batch against the built table. The table is only read here, so probe batches can
     * run on several workers at once.
     */
    def probeBatch(buildValues: Int64Column, probe: HashJoin.JoinSide): ColumnBatch =
      table.write(
        buildValues,
        ColumnHash.int64At(probe.batch, probe.key),
        ColumnHash.int64At(probe.batch, probe.value),
      )

  object BuildOnce:
    private[scarlet] def apply(table: BuildTable): BuildOnce = new BuildOnce(table)

  def buildOnce(buildKeys: Int64Column): BuildOnce = BuildOnce(indexed(buildKeys))

  /** `held` gets the bytes of each array of the table before the array is made. */
  def buildOnce(buildKeys: Int64Column, held: Reservation): BuildOnce =
    BuildOnce(indexed(buildKeys, held))

  private[scarlet] final class BuildTable(buildKeys: Int64Column, held: Reservation):
    private val rows: Int = buildKeys.length
    private val slotCapacity: Int = ColumnHash.tableSize(rows)
    private val mask: Int = slotCapacity - 1
    // The next row of the same key, or -1. Empty until two rows share a key.
    private var next: Array[Int] = Array.emptyIntArray
    private val buildKeyValues: Array[Long] = buildKeys.values
    private val keyWords: Array[Long] = buildKeys.validity.words
    private val buildAllPresent: Boolean = Validity.livePresent(keyWords, rows)
    private var uniqueKeys: Boolean = true
    def unique: Boolean = uniqueKeys
    private var mostRows: Int = 1
    def most: Int = mostRows
    // The rows of the chain that starts at a row. Empty unless a hash table has a key twice.
    private var chainRows: Array[Int] = Array.emptyIntArray
    private var intKeys: Boolean = false
    private var keyMin: Int = 0
    // A dense int range is addressed by `key - keyMin`, and a wider one by the rank of the key
    // among the build keys. Empty means the open hash table.
    private var ranked: Boolean = false
    private var ranks: KeyRanks = KeyRanks.empty
    private var denseSlots: Array[Int] = Array.emptyIntArray
    private var denseOffsets: Array[Int] = Array.emptyIntArray
    private var packedSlots: Array[Long] = Array.emptyLongArray
    private var slotKey: Array[Long] = Array.emptyLongArray
    private var head: Array[Int] = Array.emptyIntArray

    /**
     * TPC-H join keys are a tight int range. A direct slot then replaces the open-address probe. A
     * range wider than four times the build has a slot only for each key it holds. A key outside
     * int, or a range too wide to mark, keeps the hash table.
     */
    private def scanKeys(): Unit =
      var row = 0
      var fits = true
      var any = false
      var lo = Int.MaxValue
      var hi = Int.MinValue
      while (row < rows && fits) do
        if (buildAllPresent || Validity.isSet(keyWords, row)) then
          val key = buildKeyValues(row)
          if (key != key.toInt.toLong) then fits = false
          else
            val asInt = key.toInt
            if (asInt < lo) then lo = asInt
            if (asInt > hi) then hi = asInt
            any = true
        row += 1
      intKeys = fits
      if (fits && any) then
        val span = hi.toLong - lo.toLong + 1L
        val limit = math.max(rows.toLong, 1024L) * 4L
        if (span <= limit) then
          held.add(span * 4L)
          denseSlots = new Array[Int](span.toInt)
        else if (KeyRanks.fits(span, rows)) then
          // The marks take two words for 64 values. The table has a slot for each row at most.
          held.add(span / 4L + rows * 4L)
          ranks = KeyRanks(buildKeys, buildAllPresent, lo.toLong, span)
          ranked = true
          denseSlots = new Array[Int](ranks.size)
        keyMin = lo
        Arrays.fill(denseSlots, -1)
      if (!fits) then
        held.add(slotCapacity * 12L)
        slotKey = new Array[Long](slotCapacity)
        head = new Array[Int](slotCapacity)
        Arrays.fill(head, -1)
      else if (denseSlots.length == 0) then
        held.add(slotCapacity * 8L)
        packedSlots = new Array[Long](slotCapacity)

    scanKeys()

    /** The chain, made for the first key that repeats. */
    private def chained(): Array[Int] =
      if next.length == 0 then
        held.add(rows * 4L)
        next = new Array[Int](rows)
        Arrays.fill(next, -1)
      next

    private def after(row: Int): Int = if next.length == 0 then -1 else next(row)

    /** The place of `key` in a dense table, or `-1` when it has none. */
    private def place(key: Int): Int =
      if ranked then ranks.of(key.toLong)
      else
        val index = key - keyMin
        if index >= 0 && index < denseSlots.length then index else -1

    def insert(): Unit =
      if (intKeys) then
        if (denseSlots.length > 0) then
          insertDense()
          if (!uniqueKeys) then buildDenseChains()
        else insertInt()
      else insertLong()
      if (next.length > 0 && denseOffsets.length == 0) then countChains()

    /** A row links to an earlier one, so that one is counted first. */
    private def countChains(): Unit =
      held.add(rows * 4L)
      val sizes = new Array[Int](rows)
      var row = 0
      while (row < rows) do
        val earlier = next(row)
        val size = if earlier < 0 then 1 else sizes(earlier) + 1
        sizes(row) = size
        if size > mostRows then mostRows = size
        row += 1
      chainRows = sizes

    def counts(probeKeys: Int64Column): Array[Int] =
      val found = new Array[Int](probeKeys.length)
      val values = probeKeys.values
      val words = probeKeys.validity.words
      var row = 0
      while (row < found.length) do
        if Validity.isSet(words, row) then found(row) = countOf(values(row))
        row += 1
      found

    private def countOf(key: Long): Int =
      if intKeys then
        if key != key.toInt.toLong then 0
        else if denseSlots.length > 0 then
          val index = place(key.toInt)
          if index < 0 then 0
          else if denseOffsets.length > 0 then denseOffsets(index + 1) - denseOffsets(index)
          else if denseSlots(index) >= 0 then 1
          else 0
        else
          var slot = ColumnHash.mix(key.toInt) & mask
          while (packedSlots(slot) != 0L && packedSlots(slot).toInt != key.toInt) do
            slot = (slot + 1) & mask
          chainOf((packedSlots(slot) >>> 32).toInt - 1)
      else
        var slot = slotOfLong(key)
        while (head(slot) != -1 && slotKey(slot) != key) do slot = (slot + 1) & mask
        chainOf(head(slot))

    private def chainOf(first: Int): Int =
      if first < 0 then 0 else if chainRows.length == 0 then 1 else chainRows(first)

    private def insertDense(): Unit =
      val slots = denseSlots
      var row = 0
      while (row < rows) do
        if (buildAllPresent || Validity.isSet(keyWords, row)) then
          val index = place(buildKeyValues(row).toInt)
          if (slots(index) != -1) then uniqueKeys = false
          slots(index) = row
        row += 1

    /**
     * Dense keys with duplicates are stored as one contiguous segment per key in `next`, in the
     * same newest-first order the linked chain had. `denseOffsets(key)` and
     * `denseOffsets(key + 1)` bound the segment, so walking a chain reads `next` sequentially.
     */
    private def buildDenseChains(): Unit =
      val span = denseSlots.length
      held.add(span * 4L)
      val offsets = new Array[Int](span + 1)
      val values = buildKeyValues
      val slots = denseSlots
      val chain = chained()
      val words = keyWords
      val allPresent = buildAllPresent
      var row = 0
      if allPresent then
        while (row < rows) do
          offsets(place(values(row).toInt) + 1) += 1
          row += 1
      else
        while (row < rows) do
          if Validity.isSet(words, row) then offsets(place(values(row).toInt) + 1) += 1
          row += 1
      var key = 0
      while (key < span) do
        if offsets(key + 1) > mostRows then mostRows = offsets(key + 1)
        offsets(key + 1) += offsets(key)
        slots(key) = offsets(key)
        key += 1
      row = rows - 1
      if allPresent then
        while (row >= 0) do
          val index = place(values(row).toInt)
          val at = slots(index)
          chain(at) = row
          slots(index) = at + 1
          row -= 1
      else
        while (row >= 0) do
          if Validity.isSet(words, row) then
            val index = place(values(row).toInt)
            val at = slots(index)
            chain(at) = row
            slots(index) = at + 1
          row -= 1
      denseOffsets = offsets

    private def insertInt(): Unit =
      if (buildAllPresent) then
        var row = 0
        while (row < rows) do
          val key = buildKeyValues(row).toInt
          var slot = ColumnHash.mix(key) & mask
          var placed = false
          while (!placed) do
            val entry = packedSlots(slot)
            if (entry == 0L) then
              packedSlots(slot) = ((row + 1).toLong << 32) | (key.toLong & 0xffffffffL)
              placed = true
            else if (entry.toInt == key) then
              chained()(row) = (entry >>> 32).toInt - 1
              packedSlots(slot) = (entry & 0xffffffffL) | ((row + 1).toLong << 32)
              uniqueKeys = false
              placed = true
            else slot = (slot + 1) & mask
          row += 1
      else
        var row = 0
        while (row < rows) do
          // A null key stays out of the table. Its payload is 0, and inserting it would match
          // probe key 0.
          if (Validity.isSet(keyWords, row)) then
            val key = buildKeyValues(row).toInt
            var slot = ColumnHash.mix(key) & mask
            var placed = false
            while (!placed) do
              val entry = packedSlots(slot)
              if (entry == 0L) then
                packedSlots(slot) = ((row + 1).toLong << 32) | (key.toLong & 0xffffffffL)
                placed = true
              else if (entry.toInt == key) then
                chained()(row) = (entry >>> 32).toInt - 1
                packedSlots(slot) = (entry & 0xffffffffL) | ((row + 1).toLong << 32)
                uniqueKeys = false
                placed = true
              else slot = (slot + 1) & mask
          row += 1

    private def insertLong(): Unit =
      if (buildAllPresent) then
        var row = 0
        while (row < rows) do
          val key = buildKeyValues(row)
          var slot = slotOfLong(key)
          var placed = false
          while (!placed) do
            if (head(slot) == -1) then
              head(slot) = row
              slotKey(slot) = key
              placed = true
            else if (slotKey(slot) == key) then
              chained()(row) = head(slot)
              head(slot) = row
              uniqueKeys = false
              placed = true
            else slot = (slot + 1) & mask
          row += 1
      else
        var row = 0
        while (row < rows) do
          // A null key stays out of the table. Its payload is 0, and inserting it would match
          // probe key 0.
          if (Validity.isSet(keyWords, row)) then
            val key = buildKeyValues(row)
            var slot = slotOfLong(key)
            var placed = false
            while (!placed) do
              if (head(slot) == -1) then
                head(slot) = row
                slotKey(slot) = key
                placed = true
              else if (slotKey(slot) == key) then
                chained()(row) = head(slot)
                head(slot) = row
                uniqueKeys = false
                placed = true
              else slot = (slot + 1) & mask
          row += 1

    def writeIndices(probeKeys: Int64Column): (Array[Int], Array[Int], Int) =
      val room = new Reservation(MemoryScope.current)
      try writeIndices(room, probeKeys)
      finally room.close()

    private def writeIndices(
        room: Reservation,
        probeKeys: Int64Column,
    ): (Array[Int], Array[Int], Int) =
      if (intKeys) then
        if (denseSlots.length > 0) then
          if (uniqueKeys) then writeIndicesDenseUnique(room, probeKeys)
          else writeIndicesDense(room, probeKeys)
        else if (uniqueKeys) then writeIndicesIntUnique(room, probeKeys)
        else writeIndicesInt(room, probeKeys)
      else writeIndicesLong(room, probeKeys)

    /** Bytes of the two `Int` output arrays at `capacity`. */
    private def pairBytes(capacity: Int): Long = capacity.toLong * 8L

    /** Bytes of the three `Long` output arrays and their validity words at `capacity`. */
    private def tripleBytes(capacity: Int): Long =
      capacity.toLong * 24L + 3L * ((capacity.toLong + 63L) / 64L) * 8L

    private def writeIndicesDenseUnique(
        room: Reservation,
        probeKeys: Int64Column,
    ): (Array[Int], Array[Int], Int) =
      val outCapacity = math.max(16, probeKeys.length)
      room.add(pairBytes(outCapacity))
      var filled = 0
      val outBuild = new Array[Int](outCapacity)
      val outProbe = new Array[Int](outCapacity)
      val probeKeyValues = probeKeys.values
      val probeKeyWords = probeKeys.validity.words
      val probeRows = probeKeys.length
      val probeAllPresent = Validity.livePresent(probeKeyWords, probeRows)
      val slots = denseSlots
      var row = 0
      var haveLast = false
      var lastKey = 0
      var lastHead = -1
      while (row < probeRows) do
        if (probeAllPresent || Validity.isSet(probeKeyWords, row)) then
          val keyLong = probeKeyValues(row)
          if (keyLong == keyLong.toInt.toLong) then
            val key = keyLong.toInt
            val buildHead =
              if (haveLast && key == lastKey) then lastHead
              else
                val index = place(key)
                val found = if (index >= 0) then slots(index) else -1
                haveLast = true
                lastKey = key
                lastHead = found
                found
            if (buildHead != -1) then
              outBuild(filled) = buildHead
              outProbe(filled) = row
              filled += 1
        row += 1
      if (filled == 0) then (Array.emptyIntArray, Array.emptyIntArray, 0)
      else if (filled == outCapacity) then (outBuild, outProbe, filled)
      else (Arrays.copyOf(outBuild, filled), Arrays.copyOf(outProbe, filled), filled)

    private def writeIndicesIntUnique(
        room: Reservation,
        probeKeys: Int64Column,
    ): (Array[Int], Array[Int], Int) =
      val outCapacity = math.max(16, probeKeys.length)
      room.add(pairBytes(outCapacity))
      var filled = 0
      val outBuild = new Array[Int](outCapacity)
      val outProbe = new Array[Int](outCapacity)
      val probeKeyValues = probeKeys.values
      val probeKeyWords = probeKeys.validity.words
      val probeRows = probeKeys.length
      val probeAllPresent = Validity.livePresent(probeKeyWords, probeRows)
      var row = 0
      var haveLast = false
      var lastKey = 0
      var lastHead = -1
      while (row < probeRows) do
        if (probeAllPresent || Validity.isSet(probeKeyWords, row)) then
          val keyLong = probeKeyValues(row)
          if (keyLong == keyLong.toInt.toLong) then
            val key = keyLong.toInt
            val buildHead =
              if (haveLast && key == lastKey) then lastHead
              else
                var found = ColumnHash.mix(key) & mask
                var entry = 0L
                var resolved = false
                while (!resolved) do
                  entry = packedSlots(found)
                  if (entry == 0L) then resolved = true
                  else if (entry.toInt == key) then resolved = true
                  else found = (found + 1) & mask
                haveLast = true
                lastKey = key
                lastHead = if (entry == 0L) then -1 else (entry >>> 32).toInt - 1
                lastHead
            if (buildHead >= 0) then
              outBuild(filled) = buildHead
              outProbe(filled) = row
              filled += 1
        row += 1
      if (filled == 0) then (Array.emptyIntArray, Array.emptyIntArray, 0)
      else if (filled == outCapacity) then (outBuild, outProbe, filled)
      else (Arrays.copyOf(outBuild, filled), Arrays.copyOf(outProbe, filled), filled)

    private def writeIndicesDense(
        room: Reservation,
        probeKeys: Int64Column,
    ): (Array[Int], Array[Int], Int) =
      var outCapacity = math.max(16, probeKeys.length)
      room.add(pairBytes(outCapacity))
      var filled = 0
      var outBuild = new Array[Int](outCapacity)
      var outProbe = new Array[Int](outCapacity)
      val probeKeyValues = probeKeys.values
      val probeKeyWords = probeKeys.validity.words
      val probeRows = probeKeys.length
      val probeAllPresent = Validity.livePresent(probeKeyWords, probeRows)
      val offsets = denseOffsets
      val rowsByKey = next
      var row = 0
      var haveLast = false
      var lastKey = 0
      var lastStart = 0
      var lastEnd = 0
      while (row < probeRows) do
        if (probeAllPresent || Validity.isSet(probeKeyWords, row)) then
          val keyLong = probeKeyValues(row)
          if (keyLong == keyLong.toInt.toLong) then
            val key = keyLong.toInt
            val start =
              if (haveLast && key == lastKey) then lastStart
              else
                val index = place(key)
                val foundStart = if (index >= 0) then offsets(index) else 0
                lastEnd = if (index >= 0) then offsets(index + 1) else 0
                haveLast = true
                lastKey = key
                lastStart = foundStart
                foundStart
            val count = lastEnd - start
            if (count > 0) then
              val needed = filled + count
              if (needed > outCapacity) then
                val before = outCapacity
                while (outCapacity < needed) do outCapacity = ColumnHash.doubled(outCapacity)
                room.add(pairBytes(outCapacity) - pairBytes(before))
                outBuild = Arrays.copyOf(outBuild, outCapacity)
                outProbe = Arrays.copyOf(outProbe, outCapacity)
              var pos = start
              while (pos < lastEnd) do
                outBuild(filled) = rowsByKey(pos)
                outProbe(filled) = row
                filled += 1
                pos += 1
        row += 1
      if (filled == 0) then (Array.emptyIntArray, Array.emptyIntArray, 0)
      else if (filled == outCapacity) then (outBuild, outProbe, filled)
      else (Arrays.copyOf(outBuild, filled), Arrays.copyOf(outProbe, filled), filled)

    private def writeIndicesInt(
        room: Reservation,
        probeKeys: Int64Column,
    ): (Array[Int], Array[Int], Int) =
      var outCapacity = math.max(16, probeKeys.length)
      room.add(pairBytes(outCapacity))
      var filled = 0
      var outBuild = new Array[Int](outCapacity)
      var outProbe = new Array[Int](outCapacity)
      val probeKeyValues = probeKeys.values
      val probeKeyWords = probeKeys.validity.words
      val probeRows = probeKeys.length
      val probeAllPresent = Validity.livePresent(probeKeyWords, probeRows)
      var row = 0
      var haveLast = false
      var lastKey = 0
      var lastSlot = -1
      var lastHead = -1
      while (row < probeRows) do
        if (probeAllPresent || Validity.isSet(probeKeyWords, row)) then
          val keyLong = probeKeyValues(row)
          if (keyLong == keyLong.toInt.toLong) then
            val key = keyLong.toInt
            val slot =
              if (haveLast && key == lastKey) then lastSlot
              else
                var found = ColumnHash.mix(key) & mask
                var entry = 0L
                var resolved = false
                while (!resolved) do
                  entry = packedSlots(found)
                  if (entry == 0L) then resolved = true
                  else if (entry.toInt == key) then resolved = true
                  else found = (found + 1) & mask
                haveLast = true
                lastKey = key
                lastSlot = if (entry == 0L) then -1 else found
                lastHead = if (entry == 0L) then -1 else (entry >>> 32).toInt - 1
                lastSlot
            if (slot >= 0) then
              if (uniqueKeys) then
                if (filled == outCapacity) then
                  val before = outCapacity
                  outCapacity = ColumnHash.doubled(outCapacity)
                  room.add(pairBytes(outCapacity) - pairBytes(before))
                  outBuild = Arrays.copyOf(outBuild, outCapacity)
                  outProbe = Arrays.copyOf(outProbe, outCapacity)
                outBuild(filled) = lastHead
                outProbe(filled) = row
                filled += 1
              else
                var buildRow = (packedSlots(slot) >>> 32).toInt - 1
                while (buildRow != -1) do
                  if (filled == outCapacity) then
                    val before = outCapacity
                    outCapacity = ColumnHash.doubled(outCapacity)
                    room.add(pairBytes(outCapacity) - pairBytes(before))
                    outBuild = Arrays.copyOf(outBuild, outCapacity)
                    outProbe = Arrays.copyOf(outProbe, outCapacity)
                  outBuild(filled) = buildRow
                  outProbe(filled) = row
                  filled += 1
                  buildRow = after(buildRow)
        row += 1
      if (filled == 0) then (Array.emptyIntArray, Array.emptyIntArray, 0)
      else if (filled == outCapacity) then (outBuild, outProbe, filled)
      else (Arrays.copyOf(outBuild, filled), Arrays.copyOf(outProbe, filled), filled)

    private def writeIndicesLong(
        room: Reservation,
        probeKeys: Int64Column,
    ): (Array[Int], Array[Int], Int) =
      var outCapacity = math.max(16, probeKeys.length)
      room.add(pairBytes(outCapacity))
      var filled = 0
      var outBuild = new Array[Int](outCapacity)
      var outProbe = new Array[Int](outCapacity)
      val probeKeyValues = probeKeys.values
      val probeKeyWords = probeKeys.validity.words
      val probeRows = probeKeys.length
      val probeAllPresent = Validity.livePresent(probeKeyWords, probeRows)
      var row = 0
      var haveLast = false
      var lastKey = 0L
      var lastSlot = -1
      while (row < probeRows) do
        if (probeAllPresent || Validity.isSet(probeKeyWords, row)) then
          val key = probeKeyValues(row)
          val slot =
            if haveLast && key == lastKey then lastSlot
            else
              var found = slotOfLong(key)
              var resolved = false
              while (!resolved) do
                if (head(found) == -1) then resolved = true
                else if (slotKey(found) == key) then resolved = true
                else found = (found + 1) & mask
              haveLast = true
              lastKey = key
              lastSlot = if (head(found) == -1) then -1 else found
              lastSlot
          if (slot >= 0) then
            if (uniqueKeys) then
              if (filled == outCapacity) then
                val before = outCapacity
                outCapacity = ColumnHash.doubled(outCapacity)
                room.add(pairBytes(outCapacity) - pairBytes(before))
                outBuild = Arrays.copyOf(outBuild, outCapacity)
                outProbe = Arrays.copyOf(outProbe, outCapacity)
              outBuild(filled) = head(slot)
              outProbe(filled) = row
              filled += 1
            else
              var buildRow = head(slot)
              while (buildRow != -1) do
                if (filled == outCapacity) then
                  val before = outCapacity
                  outCapacity = ColumnHash.doubled(outCapacity)
                  room.add(pairBytes(outCapacity) - pairBytes(before))
                  outBuild = Arrays.copyOf(outBuild, outCapacity)
                  outProbe = Arrays.copyOf(outProbe, outCapacity)
                outBuild(filled) = buildRow
                outProbe(filled) = row
                filled += 1
                buildRow = after(buildRow)
        row += 1
      if (filled == 0) then (Array.emptyIntArray, Array.emptyIntArray, 0)
      else if (filled == outCapacity) then (outBuild, outProbe, filled)
      else (Arrays.copyOf(outBuild, filled), Arrays.copyOf(outProbe, filled), filled)

    def write(
        buildValues: Int64Column,
        probeKeys: Int64Column,
        probeValues: Int64Column,
    ): ColumnBatch =
      val room = new Reservation(MemoryScope.current)
      try write(room, buildValues, probeKeys, probeValues)
      finally room.close()

    private def write(
        room: Reservation,
        buildValues: Int64Column,
        probeKeys: Int64Column,
        probeValues: Int64Column,
    ): ColumnBatch =
      if (intKeys) then
        if (denseSlots.length > 0) then writeIntDense(room, buildValues, probeKeys, probeValues)
        else writeInt(room, buildValues, probeKeys, probeValues)
      else writeLong(room, buildValues, probeKeys, probeValues)

    private def writeIntDense(
        room: Reservation,
        buildValues: Int64Column,
        probeKeys: Int64Column,
        probeValues: Int64Column,
    ): ColumnBatch =
      var outCapacity = math.max(16, probeKeys.length)
      room.add(tripleBytes(outCapacity))
      var filled = 0
      var outKeys = new Array[Long](outCapacity)
      var outBuild = new Array[Long](outCapacity)
      var outProbe = new Array[Long](outCapacity)
      var buildWords = Validity.allocate(outCapacity)
      var probeWords = Validity.allocate(outCapacity)
      val buildValueValues = buildValues.values
      val buildValueWords = buildValues.validity.words
      val probeValueValues = probeValues.values
      val probeValueWords = probeValues.validity.words
      val probeKeyValues = probeKeys.values
      val probeKeyWords = probeKeys.validity.words
      val probeRows = probeKeys.length
      val probeAllPresent = Validity.livePresent(probeKeyWords, probeRows)
      val slots = denseSlots
      val offsets = denseOffsets
      val rowsByKey = next
      var row = 0
      while (row < probeRows) do
        if (probeAllPresent || Validity.isSet(probeKeyWords, row)) then
          val keyLong = probeKeyValues(row)
          if (keyLong == keyLong.toInt.toLong) then
            val key = keyLong.toInt
            val index = place(key)
            if (index >= 0) then
              val start = if uniqueKeys then slots(index) else offsets(index)
              val count =
                if uniqueKeys then (if start == -1 then 0 else 1)
                else offsets(index + 1) - start
              if (count > 0) then
                val needed = filled + count
                if (needed > outCapacity) then
                  val before = outCapacity
                  while (outCapacity < needed) do outCapacity = ColumnHash.doubled(outCapacity)
                  room.add(tripleBytes(outCapacity) - tripleBytes(before))
                  outKeys = Arrays.copyOf(outKeys, outCapacity)
                  outBuild = Arrays.copyOf(outBuild, outCapacity)
                  outProbe = Arrays.copyOf(outProbe, outCapacity)
                  buildWords = Validity.growWords(buildWords, outCapacity)
                  probeWords = Validity.growWords(probeWords, outCapacity)
                var pos = 0
                while (pos < count) do
                  val buildRow = if uniqueKeys then start else rowsByKey(start + pos)
                  outKeys(filled) = buildKeyValues(buildRow)
                  if (Validity.isSet(buildValueWords, buildRow)) then
                    outBuild(filled) = buildValueValues(buildRow)
                    Validity.setBit(buildWords, filled)
                  if (Validity.isSet(probeValueWords, row)) then
                    outProbe(filled) = probeValueValues(row)
                    Validity.setBit(probeWords, filled)
                  filled += 1
                  pos += 1
        row += 1
      if (filled == 0) then ColumnBatches.emptyLongJoin
      else publish(outKeys, outBuild, outProbe, buildWords, probeWords, outCapacity, filled)

    private def writeInt(
        room: Reservation,
        buildValues: Int64Column,
        probeKeys: Int64Column,
        probeValues: Int64Column,
    ): ColumnBatch =
      var outCapacity = math.max(16, probeKeys.length)
      room.add(tripleBytes(outCapacity))
      var filled = 0
      var outKeys = new Array[Long](outCapacity)
      var outBuild = new Array[Long](outCapacity)
      var outProbe = new Array[Long](outCapacity)
      var buildWords = Validity.allocate(outCapacity)
      var probeWords = Validity.allocate(outCapacity)
      val buildValueValues = buildValues.values
      val buildValueWords = buildValues.validity.words
      val probeValueValues = probeValues.values
      val probeValueWords = probeValues.validity.words
      val probeKeyValues = probeKeys.values
      val probeKeyWords = probeKeys.validity.words
      val probeRows = probeKeys.length
      val probeAllPresent = Validity.livePresent(probeKeyWords, probeRows)
      var row = 0
      while (row < probeRows) do
        if (probeAllPresent || Validity.isSet(probeKeyWords, row)) then
          val keyLong = probeKeyValues(row)
          if (keyLong == keyLong.toInt.toLong) then
            val key = keyLong.toInt
            var slot = ColumnHash.mix(key) & mask
            var entry = 0L
            var resolved = false
            while (!resolved) do
              entry = packedSlots(slot)
              if (entry == 0L) then resolved = true
              else if (entry.toInt == key) then resolved = true
              else slot = (slot + 1) & mask
            if (entry != 0L) then
              var buildRow = (entry >>> 32).toInt - 1
              while (buildRow != -1) do
                if (filled == outCapacity) then
                  val before = outCapacity
                  outCapacity = ColumnHash.doubled(outCapacity)
                  room.add(tripleBytes(outCapacity) - tripleBytes(before))
                  outKeys = Arrays.copyOf(outKeys, outCapacity)
                  outBuild = Arrays.copyOf(outBuild, outCapacity)
                  outProbe = Arrays.copyOf(outProbe, outCapacity)
                  buildWords = Validity.growWords(buildWords, outCapacity)
                  probeWords = Validity.growWords(probeWords, outCapacity)
                outKeys(filled) = buildKeyValues(buildRow)
                if (Validity.isSet(buildValueWords, buildRow)) then
                  outBuild(filled) = buildValueValues(buildRow)
                  Validity.setBit(buildWords, filled)
                if (Validity.isSet(probeValueWords, row)) then
                  outProbe(filled) = probeValueValues(row)
                  Validity.setBit(probeWords, filled)
                filled += 1
                buildRow = after(buildRow)
        row += 1
      if (filled == 0) then ColumnBatches.emptyLongJoin
      else publish(outKeys, outBuild, outProbe, buildWords, probeWords, outCapacity, filled)

    private def writeLong(
        room: Reservation,
        buildValues: Int64Column,
        probeKeys: Int64Column,
        probeValues: Int64Column,
    ): ColumnBatch =
      var outCapacity = math.max(16, probeKeys.length)
      room.add(tripleBytes(outCapacity))
      var filled = 0
      var outKeys = new Array[Long](outCapacity)
      var outBuild = new Array[Long](outCapacity)
      var outProbe = new Array[Long](outCapacity)
      var buildWords = Validity.allocate(outCapacity)
      var probeWords = Validity.allocate(outCapacity)
      val buildValueValues = buildValues.values
      val buildValueWords = buildValues.validity.words
      val probeValueValues = probeValues.values
      val probeValueWords = probeValues.validity.words
      val probeKeyValues = probeKeys.values
      val probeKeyWords = probeKeys.validity.words
      val probeRows = probeKeys.length
      var row = 0
      while (row < probeRows) {
        if (Validity.isSet(probeKeyWords, row)) then
          val key = probeKeyValues(row)
          var slot = slotOfLong(key)
          var resolved = false
          while (!resolved) {
            if (head(slot) == -1) then resolved = true
            else if (slotKey(slot) == key) then
              var buildRow = head(slot)
              while (buildRow != -1) {
                if (filled == outCapacity) then
                  val before = outCapacity
                  outCapacity = ColumnHash.doubled(outCapacity)
                  room.add(tripleBytes(outCapacity) - tripleBytes(before))
                  outKeys = Arrays.copyOf(outKeys, outCapacity)
                  outBuild = Arrays.copyOf(outBuild, outCapacity)
                  outProbe = Arrays.copyOf(outProbe, outCapacity)
                  buildWords = Validity.growWords(buildWords, outCapacity)
                  probeWords = Validity.growWords(probeWords, outCapacity)
                outKeys(filled) = buildKeyValues(buildRow)
                if (Validity.isSet(buildValueWords, buildRow)) then
                  outBuild(filled) = buildValueValues(buildRow)
                  Validity.setBit(buildWords, filled)
                if (Validity.isSet(probeValueWords, row)) then
                  outProbe(filled) = probeValueValues(row)
                  Validity.setBit(probeWords, filled)
                filled += 1
                buildRow = after(buildRow)
              }
              resolved = true
            else slot = (slot + 1) & mask
          }
        row += 1
      }
      if (filled == 0) then ColumnBatches.emptyLongJoin
      else publish(outKeys, outBuild, outProbe, buildWords, probeWords, outCapacity, filled)

    private def slotOfLong(key: Long): Int =
      ColumnHash.mixLong(key) & mask

  private def publish(
      keys: Array[Long],
      buildValues: Array[Long],
      probeValues: Array[Long],
      buildWords: Array[Long],
      probeWords: Array[Long],
      capacity: Int,
      rows: Int,
  ): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64, LogicalType.Int64),
      Vector(
        Int64Column.of(keys, Validity.prefixValid(capacity, rows), rows),
        Int64Column.of(buildValues, Validity.fromWords(buildWords, capacity), rows),
        Int64Column.of(probeValues, Validity.fromWords(probeWords, capacity), rows),
      ),
      rows,
    )
