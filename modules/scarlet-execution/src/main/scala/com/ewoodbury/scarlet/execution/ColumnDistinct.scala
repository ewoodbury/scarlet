package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, ColumnHash, WideUnique}
import com.ewoodbury.scarlet.core.internal.Partition
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * First-seen distinct of already-encoded column batches, then one partition.
 *
 * Nulls in a column compare equal. A later duplicate is dropped. This does not spill.
 *
 * A large input whose columns all hash-partition goes through the parallel grouped path
 * (`GroupList` over every column with no measures), which keeps one row per distinct key tuple.
 * That path adds a row count after the keys, which is dropped here. Small inputs, and inputs with
 * a kind the hash exchange cannot partition, keep the first-seen `WideUnique` path, so their row
 * order is unchanged.
 */
private[execution] object ColumnDistinct:

  /** Below this many rows the hash exchange costs more than the first-seen scan saves. */
  private val ParallelThreshold: Int = 1024

  def run(
      parts: Seq[Partition[?]],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    // An empty cursor publishes no partition, so there is no schema to copy. Distinct of nothing
    // is nothing; a child that did publish its schema still takes the first-seen path.
    ColumnSlices.fieldsOption(parts) match
      case None => Seq.empty[Partition[WideColumnExchange.ColumnSlice]]
      case Some(fields) =>
        val input = ColumnSlices.batchesOrEmpty(parts, fields)
        // The grouped path does not keep null keys, so a hole anywhere keeps the first-seen path.
        if input.map(_.length).sum > ParallelThreshold && partitionable(fields) && dense(input)
        then
          ColumnGroup
            .list(parts, (0 until fields.length).toVector, Vector.empty, query)
            .map(part => Partition(part.data.map(slice => keysOnly(slice, fields))))
        else
          // The grouped path above reserves through ColumnSpill.group; the first-seen path
          // builds a hash table and a kept-index array here, so reserve that working set once.
          // An empty input allocates neither, so it needs no reservation under any limit.
          val total = input.map(_.length).sum
          if total == 0 then ColumnSlices.one(fields, WideUnique(input))
          else
            val estimate =
              WideOrderSpill.retainedBytes(total, fields.size) + 8L * ColumnHash.tableSize(total)
            ColumnSlices.one(
              fields,
              PhysicalPlanner.activeQueryContext.memory.withReservation(estimate) {
                WideUnique(input)
              },
            )

  private def keysOnly(
      slice: WideColumnExchange.ColumnSlice,
      fields: Vector[ColumnField],
  ): WideColumnExchange.ColumnSlice =
    val columns = slice.batch.columns.take(fields.size)
    WideColumnExchange.ColumnSlice(
      fields,
      new ColumnBatch(columns.map(_.logicalType), columns, slice.batch.length),
    )

  private def dense(input: Seq[ColumnBatch]): Boolean =
    input.forall { batch =>
      batch.columns.forall(column => denseWords(column.validity.words, batch.length))
    }

  /** Every live row present: full words all set, tail masked. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def denseWords(words: Array[Long], length: Int): Boolean =
    if length == 0 then true
    else
      val fullWords = length >>> 6
      var index = 0
      var dense = true
      while index < fullWords && dense do
        if words(index) != -1L then dense = false
        index += 1
      if !dense then false
      else
        val tail = length & 63
        if tail == 0 then true
        else
          val mask = (1L << tail) - 1L
          (words(fullWords) & mask) == mask

  private def partitionable(fields: Vector[ColumnField]): Boolean =
    fields.forall { field =>
      field.kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Decimal(_, _) |
            ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary |
            ColumnKind.Uuid =>
          true
        case _ => false
    }
