package com.ewoodbury.scarlet.columnar

import java.util.Arrays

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

  private def indexed(buildKeys: Int64Column): BuildTable =
    val table = new BuildTable(buildKeys)
    table.insert()
    table

  private final class BuildTable(buildKeys: Int64Column):
    private val rows: Int = buildKeys.length
    private val slotCapacity: Int = ColumnHash.tableSize(rows)
    private val mask: Int = slotCapacity - 1
    private val slotKey: Array[Long] = new Array[Long](slotCapacity)
    private val head: Array[Int] = new Array[Int](slotCapacity)
    private val next: Array[Int] = new Array[Int](rows)
    private val buildKeyValues: Array[Long] = buildKeys.values
    private val keyWords: Array[Long] = buildKeys.validity.words

    Arrays.fill(head, -1)
    Arrays.fill(next, -1)

    def insert(): Unit =
      var row = 0
      while (row < rows) {
        // A null key stays out of the table. Its payload is 0, and inserting it would match
        // probe key 0.
        if (Validity.isSet(keyWords, row)) then
          val key = buildKeyValues(row)
          var slot = slotOf(key)
          var placed = false
          while (!placed) {
            if (head(slot) == -1) then
              head(slot) = row
              slotKey(slot) = key
              placed = true
            else if (slotKey(slot) == key) then
              next(row) = head(slot)
              head(slot) = row
              placed = true
            else slot = (slot + 1) & mask
          }
        row += 1
      }

    def writeIndices(probeKeys: Int64Column): (Array[Int], Array[Int], Int) =
      var outCapacity = math.max(16, probeKeys.length)
      var filled = 0
      var outBuild = new Array[Int](outCapacity)
      var outProbe = new Array[Int](outCapacity)
      val probeKeyValues = probeKeys.values
      val probeKeyWords = probeKeys.validity.words
      val probeRows = probeKeys.length
      var row = 0
      var haveLast = false
      var lastKey = 0L
      var lastSlot = -1
      while (row < probeRows) do
        if (Validity.isSet(probeKeyWords, row)) then
          val key = probeKeyValues(row)
          val slot =
            if haveLast && key == lastKey then lastSlot
            else
              var found = slotOf(key)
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
            var buildRow = head(slot)
            while (buildRow != -1) do
              if (filled == outCapacity) then
                outCapacity = ColumnHash.doubled(outCapacity)
                outBuild = Arrays.copyOf(outBuild, outCapacity)
                outProbe = Arrays.copyOf(outProbe, outCapacity)
              outBuild(filled) = buildRow
              outProbe(filled) = row
              filled += 1
              buildRow = next(buildRow)
        row += 1
      if (filled == 0) then (Array.emptyIntArray, Array.emptyIntArray, 0)
      else (Arrays.copyOf(outBuild, filled), Arrays.copyOf(outProbe, filled), filled)

    def write(
        buildValues: Int64Column,
        probeKeys: Int64Column,
        probeValues: Int64Column,
    ): ColumnBatch =
      var outCapacity = math.max(16, probeKeys.length)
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
          var slot = slotOf(key)
          var resolved = false
          while (!resolved) {
            if (head(slot) == -1) then resolved = true
            else if (slotKey(slot) == key) then
              var buildRow = head(slot)
              while (buildRow != -1) {
                if (filled == outCapacity) then
                  outCapacity = ColumnHash.doubled(outCapacity)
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
                buildRow = next(buildRow)
              }
              resolved = true
            else slot = (slot + 1) & mask
          }
        row += 1
      }
      if (filled == 0) then ColumnBatches.emptyLongJoin
      else publish(outKeys, outBuild, outProbe, buildWords, probeWords, outCapacity, filled)

    private def slotOf(key: Long): Int =
      ColumnHash.mix(java.lang.Long.hashCode(key)) & mask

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
