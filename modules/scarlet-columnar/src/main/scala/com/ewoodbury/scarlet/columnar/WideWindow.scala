package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.*

/**
 * Ranking window over already-encoded wide batches, then one batch.
 *
 * Rows are ordered by the partition keys ascending, then the window keys, then the input index. A
 * null in a key orders after every present value, in both directions. `row_number` is the 1-based
 * offset in that partition. `rank` shares a number when the window keys compare equal and then
 * skips. `dense_rank` shares a number and does not skip. This does not spill.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
object WideWindow:

  def rank(
      batches: Seq[ColumnBatch],
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
  ): ColumnBatch =
    require(calls.nonEmpty, "window needs a function")
    require(batches.nonEmpty, "window needs a batch")
    val combined = combine(batches)
    val sorted = order(combined, partitions, keys)
    append(sorted, calls, ranks(sorted, partitions, keys, calls))

  private def combine(batches: Seq[ColumnBatch]): ColumnBatch =
    val indexed = batches.toIndexedSeq
    val total = indexed.foldLeft(0)((sum, batch) => sum + batch.length)
    if indexed.size == 1 || total == 0 then indexed.head
    else WideOrder.gather(indexed, Array.tabulate(total)(index => index))

  private def order(
      batch: ColumnBatch,
      partitions: Vector[Int],
      keys: Vector[SortKey],
  ): ColumnBatch =
    val length = batch.length
    if length <= 1 then batch
    else
      val sortKeys = partitions.map(ordinal => SortKey(ordinal, descending = false)) ++ keys
      WideOrder.gather(IndexedSeq(batch), sortIndices(length, batch, sortKeys))

  private def sortIndices(
      length: Int,
      batch: ColumnBatch,
      keys: Vector[SortKey],
  ): Array[Int] =
    val boxed: Array[Integer] = Array.tabulate(length)(index => Integer.valueOf(index))
    java.util.Arrays.sort(
      boxed,
      (left: Integer, right: Integer) =>
        val compared = compareKeys(batch, keys, left.intValue, right.intValue)
        if compared != 0 then compared else Integer.compare(left, right),
    )
    val order = new Array[Int](length)
    var slot = 0
    while slot < length do
      order(slot) = boxed(slot).intValue
      slot += 1
    order

  private def ranks(
      batch: ColumnBatch,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
  ): Vector[Array[Long]] =
    val length = batch.length
    val values = calls.map(_ => new Array[Long](length))
    var row = 0
    var rowNumber = 0L
    var rank = 0L
    var dense = 0L
    while row < length do
      if row == 0 || compareOrdinals(batch, partitions, row, row - 1) != 0 then
        rowNumber = 1L
        rank = 1L
        dense = 1L
      else
        rowNumber += 1L
        if compareKeys(batch, keys, row, row - 1) != 0 then
          rank = rowNumber
          dense += 1L
      var fn = 0
      while fn < calls.size do
        values(fn)(row) = calls(fn).fn match
          case WindowFn.RowNumber => rowNumber
          case WindowFn.Rank => rank
          case WindowFn.DenseRank => dense
        fn += 1
      row += 1
    values

  private def append(
      batch: ColumnBatch,
      calls: Vector[WindowCall],
      values: Vector[Array[Long]],
  ): ColumnBatch =
    var columns = batch.columns
    var schema = batch.schema
    var fn = 0
    while fn < calls.size do
      val column = Int64Column.of(values(fn), Validity.allValid(batch.length), batch.length)
      columns = columns :+ column
      schema = schema :+ column.logicalType
      fn += 1
    new ColumnBatch(schema, columns, batch.length)

  private def compareOrdinals(
      batch: ColumnBatch,
      ordinals: Vector[Int],
      left: Int,
      right: Int,
  ): Int =
    compareKeys(batch, ordinals.map(ordinal => SortKey(ordinal, descending = false)), left, right)

  private def compareKeys(
      batch: ColumnBatch,
      keys: Vector[SortKey],
      left: Int,
      right: Int,
  ): Int =
    var slot = 0
    var compared = 0
    while slot < keys.size && compared == 0 do
      compared = compareAt(batch, keys(slot), left, right)
      slot += 1
    compared

  private def compareAt(batch: ColumnBatch, key: SortKey, left: Int, right: Int): Int =
    val column = batch.columns(key.ordinal)
    val leftPresent = column.isValid(left)
    val rightPresent = column.isValid(right)
    if leftPresent != rightPresent then if leftPresent then -1 else 1
    else if !leftPresent then 0
    else
      val compared = column match
        case ints: Int32Column => Integer.compare(ints.values(left), ints.values(right))
        case longs: Int64Column => java.lang.Long.compare(longs.values(left), longs.values(right))
        case reals: Float64Column =>
          java.lang.Double.compare(reals.values(left), reals.values(right))
        case texts: DictUtf8Column =>
          TextRule.compare(
            texts.dictionary(texts.codes(left)),
            texts.dictionary(texts.codes(right)),
          )
        case decimals: DecimalColumn =>
          DecimalRules.compare(
            decimals.values(left),
            decimals.scale,
            decimals.values(right),
            decimals.scale,
          )
        case other =>
          throw new IllegalArgumentException(s"window key ${key.ordinal} is ${other.logicalType}")
      if key.descending then -compared else compared
