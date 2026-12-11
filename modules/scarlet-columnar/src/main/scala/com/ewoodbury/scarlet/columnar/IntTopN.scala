package com.ewoodbury.scarlet.columnar

import java.util.concurrent.atomic.AtomicInteger

import com.ewoodbury.scarlet.core.SortKey

/**
 * Top-N and full sort of int pairs by effective value descending, then effective key ascending.
 *
 * A null value or key orders as zero and stays null. Ties keep input order: the earlier source
 * batch, then the smaller row id. The selected and batch entries are [[WideOrder.sort]] and
 * [[WideOrder.top]] on those two keys, the same code as a SQL `ORDER BY`.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object IntTopN:

  private val batchCalls = new AtomicInteger

  /**
   * [[sortSelected]] and [[takeSelected]] calls since the last [[resetBatchesForTest]].
   * [[sortBatches]] and [[takeBatches]] count through those entries.
   */
  private[scarlet] def batchCallsForTest: Int = batchCalls.get

  /** Clears [[batchCallsForTest]]. */
  private[scarlet] def resetBatchesForTest(): Unit =
    batchCalls.set(0)

  def takeSelected(selected: Vector[Selected], limit: Int): ColumnBatch =
    require(limit >= 0, s"top-N limit must be non-negative, got $limit")
    ordered(selected.map(pairsOf), Some(limit))

  def takeBatches(batches: Vector[ColumnBatch], limit: Int): ColumnBatch =
    require(limit >= 0, s"top-N limit must be non-negative, got $limit")
    ordered(batches.map(checked), Some(limit))

  def sortSelected(selected: Vector[Selected]): Vector[ColumnBatch] =
    Vector(ordered(selected.map(pairsOf), None))

  def sortBatches(batches: Vector[ColumnBatch]): Vector[ColumnBatch] =
    Vector(ordered(batches.map(checked), None))

  private def checked(batch: ColumnBatch): ColumnBatch =
    val _ = checkedPair(batch)
    batch

  /** The selected rows of one pair batch, copied out in row order. */
  private def pairsOf(one: Selected): ColumnBatch =
    val (keys, values) = checkedPair(one.batch)
    val columns = Vector(keys, values).map(ColumnBatches.gather(_, one.rows, one.count, one.count))
    new ColumnBatch(one.batch.schema, columns, one.count)

  /**
   * [[WideOrder]] on value descending, then key ascending, ties in input order. A null orders as
   * zero: when any pair holds one, the sort reads zero-filled copies appended as columns 2 and 3,
   * and the output keeps the original columns, nulls and all. `limit` [[None]] is the full sort.
   */
  private def ordered(
      batches: Vector[ColumnBatch],
      limit: Option[Int],
  ): ColumnBatch =
    val _ = batchCalls.incrementAndGet()
    val parts = batches.filter(_.length > 0)
    val total = parts.foldLeft(0L)(_ + _.length)
    require(total <= Int.MaxValue.toLong, s"int top-N input reached $total rows")
    if parts.isEmpty || limit.contains(0) then ColumnBatches.emptyIntPairs
    else
      val zeroed = parts.exists(_.columns.exists(c => !Validity.livePresent(c.validity, c.length)))
      val views =
        if !zeroed then parts
        else
          parts.map(b =>
            new ColumnBatch(b.schema ++ b.schema, b.columns ++ b.columns.map(zero), b.length),
          )
      val keys =
        if zeroed then Vector(SortKey(3, true), SortKey(2, false))
        else Vector(SortKey(1, true), SortKey(0, false))
      val out = limit match
        case Some(n) if n < total => WideOrder.top(views, keys, n, 1)
        case _ => WideOrder.sort(views, keys)
      if !zeroed then out else new ColumnBatch(out.schema.take(2), out.columns.take(2), out.length)

  /** The column with every null read as zero, all present. */
  private def zero(column: Column): Column = column match
    case ints: Int32Column =>
      val out = new Array[Int](ints.length)
      var row = 0
      while row < ints.length do
        if Validity.isSet(ints.validity.words, row) then out(row) = ints.values(row)
        row += 1
      Int32Column.of(out, Validity.allValid(ints.length), ints.length)
    case other => other

  private def checkedPair(batch: ColumnBatch): (Int32Column, Int32Column) =
    require(
      batch.columns.length == 2,
      s"int top-N expected two Int32 columns, got ${batch.schema.mkString("[", ", ", "]")}",
    )
    val keys = ColumnHash.int32At(batch, 0)
    val values = ColumnHash.int32At(batch, 1)
    require(
      keys.length == batch.length && values.length == batch.length,
      s"key length ${keys.length}, value length ${values.length}, and batch length ${batch.length} disagree",
    )
    (keys, values)
