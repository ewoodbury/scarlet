package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import com.ewoodbury.scarlet.core.Cell
import com.ewoodbury.scarlet.core.internal.{Decimal38, DecimalRules, MemoryScope, Reservation}

/**
 * Inner hash join of decimal keys and `Int64` row indices.
 *
 * The table is the long shuffle-hash shape, except the slot key is the canonical scaled long:
 * equal values at different scales share a slot. A null key is not inserted and is not probed. A
 * key of more than 18 digits is found in a map beside the table. Output is
 * `(unscaled, build, probe)` as longs so [[WideJoin]] can gather by those indices. This kernel
 * does not read the spill budget.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object DecimalHashJoin:

  def inner(build: HashJoin.JoinSide, probe: HashJoin.JoinSide): ColumnBatch =
    val buildKeys = ColumnHash.decimalAt(build.batch, build.key)
    val buildValues = ColumnHash.int64At(build.batch, build.value)
    val probeKeys = ColumnHash.decimalAt(probe.batch, probe.key)
    val probeValues = ColumnHash.int64At(probe.batch, probe.value)
    require(buildKeys.length == buildValues.length, "build key and value columns differ in length")
    require(probeKeys.length == probeValues.length, "probe key and value columns differ in length")
    if (buildKeys.length == 0 || probeKeys.length == 0) then ColumnBatches.emptyLongJoin
    else indexed(buildKeys, buildValues).write(probeKeys, probeValues)

  private def indexed(buildKeys: DecimalColumn, buildValues: Int64Column): BuildTable =
    val table = new BuildTable(buildKeys, buildValues)
    table.insert()
    table

  /** A build table hashed once and probed from many probe batches, as a broadcast join does. */
  final class BuildOnce private[scarlet] (private val table: BuildTable):
    def write(probeKeys: DecimalColumn, probeValues: Int64Column): ColumnBatch =
      if (probeKeys.length == 0) then ColumnBatches.emptyLongJoin
      else table.write(probeKeys, probeValues)

  object BuildOnce:
    private[scarlet] def apply(table: BuildTable): BuildOnce = new BuildOnce(table)

  def buildOnce(buildKeys: DecimalColumn, buildValues: Int64Column): BuildOnce =
    BuildOnce(indexed(buildKeys, buildValues))

  private[scarlet] final class BuildTable(buildKeys: DecimalColumn, buildValues: Int64Column):
    private val rows: Int = buildKeys.length
    private val slotCapacity: Int = ColumnHash.tableSize(rows)
    private val mask: Int = slotCapacity - 1
    private val slotUnscaled: Array[Long] = new Array[Long](slotCapacity)
    private val slotScale: Array[Int] = new Array[Int](slotCapacity)
    private val head: Array[Int] = new Array[Int](slotCapacity)
    private val next: Array[Int] = new Array[Int](rows)
    private val buildKeyValues: Array[Long] = buildKeys.lows
    private val buildScale: Int = buildKeys.scale
    private val keyWords: Array[Long] = buildKeys.validity.words
    // The first row of each key that still has more than 18 digits without its trailing zeros.
    private val wideHead = new java.util.HashMap[Cell, Int]()

    Arrays.fill(head, -1)
    Arrays.fill(next, -1)

    def insert(): Unit =
      var row = 0
      while (row < rows) {
        if (Validity.isSet(keyWords, row)) then
          if buildKeys.isWide then insertCell(row)
          else
            val (key, scale) = DecimalRules.canonical(buildKeyValues(row), buildScale)
            insertAt(row, key, scale)
        row += 1
      }

    private def insertCell(row: Int): Unit =
      Decimal38.keyCell(buildKeys.bigAt(row), buildScale) match
        case Cell.Decimal(_, scale, key) => insertAt(row, key, scale)
        case wide =>
          next(row) = wideHead.getOrDefault(wide, -1)
          val _ = wideHead.put(wide, row)

    private def insertAt(row: Int, key: Long, scale: Int): Unit =
      var slot = slotOf(key, scale)
      var placed = false
      while (!placed) {
        if (head(slot) == -1) then
          head(slot) = row
          slotUnscaled(slot) = key
          slotScale(slot) = scale
          placed = true
        else if (slotUnscaled(slot) == key && slotScale(slot) == scale) then
          next(row) = head(slot)
          head(slot) = row
          placed = true
        else slot = (slot + 1) & mask
      }

    /** The first build row of this key, or -1. */
    private def firstRow(key: Long, scale: Int): Int =
      var slot = slotOf(key, scale)
      while head(slot) != -1 && (slotUnscaled(slot) != key || slotScale(slot) != scale) do
        slot = (slot + 1) & mask
      head(slot)

    private def firstRow(probeKeys: DecimalColumn, row: Int): Int =
      if probeKeys.isWide then
        Decimal38.keyCell(probeKeys.bigAt(row), probeKeys.scale) match
          case Cell.Decimal(_, scale, key) => firstRow(key, scale)
          case wide => wideHead.getOrDefault(wide, -1)
      else
        val (key, scale) = DecimalRules.canonical(probeKeys.lows(row), probeKeys.scale)
        firstRow(key, scale)

    def write(probeKeys: DecimalColumn, probeValues: Int64Column): ColumnBatch =
      val room = new Reservation(MemoryScope.current)
      try write(room, probeKeys, probeValues)
      finally room.close()

    private def write(
        room: Reservation,
        probeKeys: DecimalColumn,
        probeValues: Int64Column,
    ): ColumnBatch =
      var outCapacity = math.max(16, probeKeys.length)
      room.add(outCapacity.toLong * 24L + 3L * ((outCapacity.toLong + 63L) / 64L) * 8L)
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
      val probeKeyWords = probeKeys.validity.words
      val probeRows = probeKeys.length
      var row = 0
      while (row < probeRows) {
        if (Validity.isSet(probeKeyWords, row)) then
          var buildRow = firstRow(probeKeys, row)
          while (buildRow != -1) {
            if (filled == outCapacity) then
              val before = outCapacity
              outCapacity = ColumnHash.doubled(outCapacity)
              room.add(
                outCapacity.toLong * 24L + 3L * ((outCapacity.toLong + 63L) / 64L) * 8L -
                  (before.toLong * 24L + 3L * ((before.toLong + 63L) / 64L) * 8L),
              )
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
        row += 1
      }
      if (filled == 0) then ColumnBatches.emptyLongJoin
      else publish(outKeys, outBuild, outProbe, buildWords, probeWords, outCapacity, filled)

    private def slotOf(key: Long, scale: Int): Int =
      ColumnHash.mix(DecimalRules.hash(key, scale)) & mask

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
