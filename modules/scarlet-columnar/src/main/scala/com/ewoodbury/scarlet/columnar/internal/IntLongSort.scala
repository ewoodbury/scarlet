package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}

/**
 * In-memory sort of published `(Int32, Int64)` pairs.
 *
 * Key order is the int ascending. Value order is the long descending, then the int ascending. A
 * null orders as zero and stays null. Ties keep input order. Rank boundaries are [[RankBounds]].
 * There is no spill. This is not [[RankSplitLong]] and not [[ValueSort]].
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object IntLongSort:

  private val Schema = Vector(LogicalType.Int32, LogicalType.Int64)

  def byKey(batches: Vector[ColumnBatch], partitions: Int): Vector[ColumnBatch] =
    withReservation(estimate(batches)) {
      PairSortSupport.sortedPairs(
        batches,
        partitions,
        "int-long sort needs at least one batch",
        empty,
        batch => { val _ = checked(batch) },
        refs,
        keyCompare,
        gather,
      )
    }

  def byValueDesc(batches: Vector[ColumnBatch], partitions: Int): Vector[ColumnBatch] =
    withReservation(estimate(batches)) {
      PairSortSupport.sortedPairs(
        batches,
        partitions,
        "int-long sort needs at least one batch",
        empty,
        batch => { val _ = checked(batch) },
        refs,
        valueCompare,
        gather,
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

  // Floor estimate, not a heap measurement: one Ref object and its order-array slot, plus the
  // gathered key and value arrays and validity bits for the row.
  private def estimate(batches: Vector[ColumnBatch]): Long =
    batches.foldLeft(0L)((total, batch) => total + batch.length) * 48L

  private def refs(batches: Vector[ColumnBatch], rows: Int): Array[Ref] =
    val batchArr = batches.toArray
    val order = new Array[Ref](rows)
    var batch = 0
    var cursor = 0
    while (batch < batchArr.length) {
      val current = batchArr(batch)
      val (keys, values) = checked(current)
      val keyWords = keys.validity.words
      val valueWords = values.validity.words
      var row = 0
      while (row < current.length) {
        val key = if (Validity.isSet(keyWords, row)) keys.values(row) else 0
        val value = if (Validity.isSet(valueWords, row)) values.values(row) else 0L
        order(cursor) = new Ref(batch, row, key, value)
        cursor += 1
        row += 1
      }
      batch += 1
    }
    order

  private def gather(
      batches: Vector[ColumnBatch],
      order: Array[Ref],
      start: Int,
      size: Int,
  ): ColumnBatch =
    val batchArr = batches.toArray
    val keys = new Array[Int](size)
    val values = new Array[Long](size)
    val keyWords = Validity.allocate(size)
    val valueWords = Validity.allocate(size)
    var out = 0
    while (out < size) {
      val ref = order(start + out)
      val (srcKeys, srcValues) = checked(batchArr(ref.batch))
      if (Validity.isSet(srcKeys.validity.words, ref.row)) then
        keys(out) = srcKeys.values(ref.row)
        Validity.setBit(keyWords, out)
      if (Validity.isSet(srcValues.validity.words, ref.row)) then
        values(out) = srcValues.values(ref.row)
        Validity.setBit(valueWords, out)
      out += 1
    }
    new ColumnBatch(
      Schema,
      Vector(
        Int32Column.of(keys, Validity.fromWords(keyWords, size), size),
        Int64Column.of(values, Validity.fromWords(valueWords, size), size),
      ),
      size,
    )

  private def checked(batch: ColumnBatch): (Int32Column, Int64Column) =
    require(
      batch.columns.length == 2,
      s"int-long sort expected two columns, got ${batch.columns.length}",
    )
    val keys = ColumnHash.int32At(batch, 0)
    val values = ColumnHash.int64At(batch, 1)
    require(
      keys.length == batch.length && values.length == batch.length,
      s"key length ${keys.length} and value length ${values.length} disagree with ${batch.length}",
    )
    (keys, values)

  private def empty: ColumnBatch =
    val keys = Int32Column.of(Array.empty[Int], Validity.allValid(0), 0)
    val values = Int64Column.of(Array.empty[Long], Validity.allValid(0), 0)
    new ColumnBatch(Schema, Vector(keys, values), 0)

  private val keyCompare: java.util.Comparator[Ref] = (left, right) =>
    val byKey = java.lang.Integer.compare(left.key, right.key)
    if (byKey != 0) then byKey else tie(left, right)

  private val valueCompare: java.util.Comparator[Ref] = (left, right) =>
    val byValue = java.lang.Long.compare(right.value, left.value)
    if (byValue != 0) then byValue
    else
      val byKey = java.lang.Integer.compare(left.key, right.key)
      if (byKey != 0) then byKey else tie(left, right)

  private def tie(left: Ref, right: Ref): Int =
    PairSortSupport.inputOrder(left.batch, left.row, right.batch, right.row)

  private final class Ref(val batch: Int, val row: Int, val key: Int, val value: Long)
