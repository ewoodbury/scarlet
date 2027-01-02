package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.{DecimalRules, FloatOrder, SortKey, UnsupportedColumn}

/**
 * Where partitions and peer groups start in a batch already sorted by the window order.
 *
 * Each key column is resolved once, then compared with the row before it once. The window measures
 * and ranking read these flags instead of resolving the sort keys for every row.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class WideWindowBounds(
    val opens: Array[Boolean],
    val turns: Array[Boolean],
):
  def length: Int = opens.length

  /**
   * One int per partition, in sorted order. Scanning `opens` is linear and only Ntile needs it.
   */
  def partitionSizes(): Array[Int] =
    var count = 0
    var row = 0
    while row < opens.length do
      if opens(row) then count += 1
      row += 1
    val sizes = new Array[Int](count)
    var start = 0
    var part = 0
    row = 0
    while row < opens.length do
      if row > start && opens(row) then
        sizes(part) = row - start
        part += 1
        start = row
      row += 1
    if start < opens.length then sizes(part) = opens.length - start
    sizes

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideWindowBounds:

  def of(
      batch: ColumnBatch,
      partitions: Vector[Int],
      keys: Vector[SortKey],
  ): WideWindowBounds =
    val rows = batch.length
    val opens = new Array[Boolean](rows)
    val turns = new Array[Boolean](rows)
    val partColumns = partitions.map(ordinal => WideOrderColumns.columnAt(batch, ordinal)).toArray
    val keyColumns = keys.map(key => WideOrderColumns.columnAt(batch, key.ordinal)).toArray
    var row = 0
    while row < rows do
      val newPartition = row == 0 || !equalColumns(partColumns, row)
      opens(row) = newPartition
      turns(row) = newPartition || !equalColumns(keyColumns, row)
      row += 1
    new WideWindowBounds(opens, turns)

  private def equalColumns(columns: Array[Column], row: Int): Boolean =
    var at = 0
    while at < columns.length && equalAt(columns(at), row) do at += 1
    at == columns.length

  private def equalAt(column: Column, row: Int): Boolean =
    val prior = row - 1
    val here = Validity.isSet(column.validity.words, row)
    val before = Validity.isSet(column.validity.words, prior)
    if here != before then false
    else if !here then true
    else
      column match
        case bools: BoolColumn => bools.values(row) == bools.values(prior)
        case ints: Int32Column => ints.values(row) == ints.values(prior)
        case dates: DateColumn => dates.values(row) == dates.values(prior)
        case longs: Int64Column => longs.values(row) == longs.values(prior)
        case stamps: TimestampColumn => stamps.values(row) == stamps.values(prior)
        case times: TimeColumn => times.values(row) == times.values(prior)
        case reals: Float64Column =>
          FloatOrder.compare(reals.values(row), reals.values(prior)) == 0
        case texts: DictUtf8Column =>
          texts.texts.compare(texts.codes(row), texts.codes(prior)) == 0
        case decimals: DecimalColumn if decimals.isWide =>
          Decimal128Expr.orderAt(decimals, prior, decimals, row) == 0
        case decimals: DecimalColumn =>
          DecimalRules.compare(
            decimals.values(prior),
            decimals.scale,
            decimals.values(row),
            decimals.scale,
          ) == 0
        case binaries: BinaryColumn =>
          BinaryKey.compareBinary(
            binaries.bytes,
            binaries.offsets(prior),
            binaries.offsets(prior + 1),
            binaries.bytes,
            binaries.offsets(row),
            binaries.offsets(row + 1),
          ) == 0
        case uuids: UuidColumn =>
          BinaryKey.compareUuid(
            uuids.msbs(prior),
            uuids.lssbs(prior),
            uuids.msbs(row),
            uuids.lssbs(row),
          ) == 0
        case nested: NestedColumn => UnsupportedColumn.nested(nested.kind)
        case other =>
          throw new IllegalArgumentException(s"window key is ${other.logicalType}")
