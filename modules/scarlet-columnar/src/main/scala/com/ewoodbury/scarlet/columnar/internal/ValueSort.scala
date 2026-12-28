package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}

/**
 * In-memory value sort of published long pairs and string pairs.
 *
 * Order is effective value descending, then effective key ascending, then input order. A null long
 * orders as zero and stays null. A null string key orders as `""` and stays null. A null int value
 * orders as zero and stays null. Rank boundaries are [[RankBounds]]. There is no spill. This is
 * not [[RankSplitLong]] and not [[StringRankSplit]].
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object ValueSort:

  def longPairs(batches: Vector[ColumnBatch], partitions: Int): Vector[ColumnBatch] =
    withReservation(longEstimate(batches)) {
      PairSortSupport.sortedPairs(
        batches,
        partitions,
        "value sort needs at least one batch",
        ColumnBatches.emptyLongPairs,
        batch => { val _ = checkedLong(batch) },
        longOrder,
        longCompare,
        gatherLong,
      )
    }

  def stringPairs(batches: Vector[ColumnBatch], partitions: Int): Vector[ColumnBatch] =
    withReservation(stringEstimate(batches)) {
      PairSortSupport.sortedPairs(
        batches,
        partitions,
        "value sort needs at least one batch",
        ColumnBatches.emptyStringPairs,
        batch => { val _ = checkedString(batch) },
        stringOrder,
        stringCompare,
        gatherString,
      )
    }

  /**
   * Holds this sort's working set against `QueryOptions.current.memoryLimitBytes`, when a limit is
   * bound on this thread. The execution module's query account is not visible from this module, so
   * the reservation is a local per-thread held-bytes total: nested sorts on the same thread
   * accumulate, and every reservation is released in `finally`, on success and on failure. It
   * bounds only what this object holds, not the query's other working sets.
   */
  private val heldBytes = new ThreadLocal[Long]:
    override def initialValue(): Long = 0L

  /** Bytes currently held by reservations on this thread; zero outside a sort. */
  private[scarlet] def heldBytesForTest: Long = heldBytes.get()

  private def withReservation[A](bytes: Long)(body: => A): A =
    val next = heldBytes.get() + bytes
    QueryOptions.current.memoryLimitBytes.foreach { limit =>
      if next > limit then throw new MemoryLimitExceededException(limit, next)
    }
    heldBytes.set(next)
    try body
    finally heldBytes.set(heldBytes.get() - bytes)

  private def rowCount(batches: Vector[ColumnBatch]): Long =
    batches.foldLeft(0L)((total, batch) => total + batch.length)

  // Floor estimates, not heap measurements: one ref object and its order-array slot, plus the
  // gathered output arrays and validity bits for the row.
  private def longEstimate(batches: Vector[ColumnBatch]): Long = rowCount(batches) * 56L

  private def stringEstimate(batches: Vector[ColumnBatch]): Long = rowCount(batches) * 48L

  private def longOrder(batches: Vector[ColumnBatch], rows: Int): Array[LongRef] =
    val batchArr = batches.toArray
    val order = new Array[LongRef](rows)
    var batch = 0
    var cursor = 0
    while (batch < batchArr.length) {
      val current = batchArr(batch)
      val (keys, values) = checkedLong(current)
      val keyWords = keys.validity.words
      val valueWords = values.validity.words
      var row = 0
      while (row < current.length) {
        val key = if (Validity.isSet(keyWords, row)) keys.values(row) else 0L
        val value = if (Validity.isSet(valueWords, row)) values.values(row) else 0L
        order(cursor) = new LongRef(batch, row, key, value)
        cursor += 1
        row += 1
      }
      batch += 1
    }
    order

  private def stringOrder(batches: Vector[ColumnBatch], rows: Int): Array[StringRef] =
    val batchArr = batches.toArray
    val order = new Array[StringRef](rows)
    var batch = 0
    var cursor = 0
    while (batch < batchArr.length) {
      val current = batchArr(batch)
      val (keys, values) = checkedString(current)
      val keyWords = keys.validity.words
      val valueWords = values.validity.words
      var row = 0
      while (row < current.length) {
        val key =
          if (Validity.isSet(keyWords, row)) keys.dictionary(keys.codes(row)) else ""
        val value = if (Validity.isSet(valueWords, row)) values.values(row) else 0
        order(cursor) = new StringRef(batch, row, key, value)
        cursor += 1
        row += 1
      }
      batch += 1
    }
    order

  private def gatherLong(
      batches: Vector[ColumnBatch],
      order: Array[LongRef],
      start: Int,
      size: Int,
  ): ColumnBatch =
    val keys = new Array[Long](size)
    val values = new Array[Long](size)
    val batchArr = batches.toArray
    val keyWords = Validity.allocate(size)
    val valueWords = Validity.allocate(size)
    var out = 0
    while (out < size) {
      val ref = order(start + out)
      val (srcKeys, srcValues) = checkedLong(batchArr(ref.batch))
      if (Validity.isSet(srcKeys.validity.words, ref.row)) then
        keys(out) = srcKeys.values(ref.row)
        Validity.setBit(keyWords, out)
      if (Validity.isSet(srcValues.validity.words, ref.row)) then
        values(out) = srcValues.values(ref.row)
        Validity.setBit(valueWords, out)
      out += 1
    }
    RankScatterLong.pairs(keys, keyWords, values, valueWords, size)

  private def gatherString(
      batches: Vector[ColumnBatch],
      order: Array[StringRef],
      start: Int,
      size: Int,
  ): ColumnBatch =
    val batchArr = batches.toArray
    val sink = new StringRankScatter.Sink(size)
    var out = 0
    while (out < size) {
      val ref = order(start + out)
      val (srcKeys, srcValues) = checkedString(batchArr(ref.batch))
      val keyOn = Validity.isSet(srcKeys.validity.words, ref.row)
      val valueOn = Validity.isSet(srcValues.validity.words, ref.row)
      val key = if (keyOn) srcKeys.dictionary(srcKeys.codes(ref.row)) else ""
      val value = if (valueOn) srcValues.values(ref.row) else 0
      sink.write(keyOn, key, valueOn, value)
      out += 1
    }
    sink.toBatch

  private def checkedLong(batch: ColumnBatch): (Int64Column, Int64Column) =
    require(
      batch.columns.length == 2,
      s"value sort expected two columns, got ${batch.columns.length}",
    )
    val keys = ColumnHash.int64At(batch, 0)
    val values = ColumnHash.int64At(batch, 1)
    require(
      keys.length == batch.length && values.length == batch.length,
      s"key length ${keys.length} and value length ${values.length} disagree with ${batch.length}",
    )
    (keys, values)

  private def checkedString(batch: ColumnBatch): (DictUtf8Column, Int32Column) =
    require(
      batch.columns.length == 2,
      s"value sort expected two columns, got ${batch.columns.length}",
    )
    val keys = ColumnKernel.asUtf8(ColumnKernel.columnAt(batch, 0), 0)
    val values = ColumnHash.int32At(batch, 1)
    require(
      keys.length == batch.length && values.length == batch.length,
      s"key length ${keys.length} and value length ${values.length} disagree with ${batch.length}",
    )
    (keys, values)

  private val longCompare: java.util.Comparator[LongRef] = (left, right) =>
    val byValue = java.lang.Long.compare(right.value, left.value)
    if (byValue != 0) then byValue
    else
      val byKey = java.lang.Long.compare(left.key, right.key)
      if (byKey != 0) then byKey
      else PairSortSupport.inputOrder(left.batch, left.row, right.batch, right.row)

  private val stringCompare: java.util.Comparator[StringRef] = (left, right) =>
    val byValue = java.lang.Integer.compare(right.value, left.value)
    if (byValue != 0) then byValue
    else
      val byKey = left.key.compareTo(right.key)
      if (byKey != 0) then byKey
      else PairSortSupport.inputOrder(left.batch, left.row, right.batch, right.row)

  private final class LongRef(val batch: Int, val row: Int, val key: Long, val value: Long)

  private final class StringRef(val batch: Int, val row: Int, val key: String, val value: Int)
