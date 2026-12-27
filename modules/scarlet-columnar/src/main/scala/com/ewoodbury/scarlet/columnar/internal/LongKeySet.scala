package com.ewoodbury.scarlet.columnar.internal

/**
 * A set of distinct long keys built from one key column, for semi/anti `EXISTS` probing.
 *
 * Build inserts only present keys; a null inner key is never inserted. Probe scans the outer key
 * column once and emits each matching outer row at most once, however many times the inner key
 * repeats. A null outer key never matches. An empty build matches nothing. No count or other
 * measure is computed and no grouping kernel runs.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] final class LongKeySet private (
    private val slots: Array[Long],
    private val used: Array[Boolean],
    val size: Int,
):
  private val mask: Int = slots.length - 1

  private def slotOf(key: Long): Int =
    ((key * 0x9e3779b97f4a7c15L) >>> 1).toInt & mask

  private def contains(key: Long): Boolean =
    var slot = slotOf(key)
    while used(slot) do
      if slots(slot) == key then return true
      slot = (slot + 1) & mask
    false

  /** Outer rows whose present key is in the set, ascending, each at most once. */
  def probe(column: Column): (Array[Int], Int) =
    val hits = new Array[Int](column.length)
    var count = 0
    var row = 0
    while row < column.length do
      if column.isValid(row) && contains(LongKeySet.keyAt(column, row)) then
        hits(count) = row
        count += 1
      row += 1
    (hits, count)

  /** Outer rows whose present key is not in the set, plus every null outer key, ascending. */
  def probeAnti(column: Column): (Array[Int], Int) =
    val hits = new Array[Int](column.length)
    var count = 0
    var row = 0
    while row < column.length do
      if !column.isValid(row) || !contains(LongKeySet.keyAt(column, row)) then
        hits(count) = row
        count += 1
      row += 1
    (hits, count)

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object LongKeySet:

  private[columnar] def keyAt(column: Column, row: Int): Long = column match
    case int32: Int32Column => int32.values(row).toLong
    case int64: Int64Column => int64.values(row)
    case date: DateColumn => date.values(row).toLong
    case timestamp: TimestampColumn => timestamp.values(row)
    case time: TimeColumn => time.values(row)
    case other =>
      throw new IllegalArgumentException(
        s"LongKeySet needs an int, long, date, timestamp, or time key, found ${other.logicalType}",
      )

  private def capacityFor(rows: Int): Int =
    var capacity = 16
    while capacity < rows * 2 + 1 do capacity *= 2
    capacity

  /** Builds the set from one key column; present keys only, duplicates collapse. */
  def build(column: Column): LongKeySet =
    val slots = new Array[Long](capacityFor(column.length))
    val used = new Array[Boolean](slots.length)
    val mask = slots.length - 1
    var size = 0
    var row = 0
    while row < column.length do
      if column.isValid(row) then
        val key = keyAt(column, row)
        var slot = ((key * 0x9e3779b97f4a7c15L) >>> 1).toInt & mask
        while used(slot) && slots(slot) != key do slot = (slot + 1) & mask
        if !used(slot) then
          used(slot) = true
          slots(slot) = key
          size += 1
      row += 1
    new LongKeySet(slots, used, size)

  /** Builds the set from the key column at `ordinal` of one batch. */
  def build(batch: ColumnBatch, ordinal: Int): LongKeySet =
    build(ColumnKernel.columnAt(batch, ordinal))

  /** Probes the key column at `ordinal` of one batch. */
  def probe(set: LongKeySet, batch: ColumnBatch, ordinal: Int): (Array[Int], Int) =
    set.probe(ColumnKernel.columnAt(batch, ordinal))

  /** Anti-probes the key column at `ordinal` of one batch. */
  def probeAnti(set: LongKeySet, batch: ColumnBatch, ordinal: Int): (Array[Int], Int) =
    set.probeAnti(ColumnKernel.columnAt(batch, ordinal))
