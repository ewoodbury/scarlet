package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.{SortKey, UnsupportedColumn}

/**
 * Input order of a window: partition keys ascending, then window keys, then input order.
 *
 * The keys are extracted once and sorted by [[WideOrder]], so a comparison never looks up a column
 * or its kind. A Bool key sorts as its stored 0/1 int, and a narrow decimal key as its unscaled
 * long: the same order, with the primitive sort keys that [[WideOrder]] has radices for. Input
 * batches are joined first, so the sort gathers from one batch.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideWindowSort:

  def ordered(
      batches: Seq[ColumnBatch],
      partitions: Vector[Int],
      keys: Vector[SortKey],
  ): ColumnBatch =
    require(batches.nonEmpty, "window needs a batch")
    val sortKeys = partitions.map(ordinal => SortKey(ordinal, descending = false)) ++ keys
    val indexed = batches.toIndexedSeq
    val joined =
      if indexed.sizeIs == 1 then indexed else IndexedSeq(ColumnBatches.concat(indexed.toVector))
    val first =
      joined.headOption.getOrElse(throw new IllegalArgumentException("window needs a batch"))
    if sortKeys.isEmpty || first.length <= 1 then first
    else
      sortKeys.foreach { key =>
        WideOrderColumns.columnAt(first, key.ordinal) match
          case nested: NestedColumn => UnsupportedColumn.nested(nested.kind)
          case _ => ()
      }
      val primitiveKeys = primitiveKeyOrdinals(first, sortKeys)
      if primitiveKeys.isEmpty then WideOrder.sort(joined, sortKeys)
      else
        val transformed = joined.map(batch => asPrimitive(batch, primitiveKeys))
        restore(WideOrder.sort(transformed, sortKeys), first, primitiveKeys)

  private def primitiveKeyOrdinals(batch: ColumnBatch, keys: Vector[SortKey]): Vector[Int] =
    keys
      .map(_.ordinal)
      .distinct
      .filter { ordinal =>
        WideOrderColumns.columnAt(batch, ordinal) match
          case _: BoolColumn => true
          case decimals: DecimalColumn => !decimals.isWide
          case _ => false
      }

  private def asPrimitive(batch: ColumnBatch, ordinals: Vector[Int]): ColumnBatch =
    val columns = batch.columns.zipWithIndex.map { (column, ordinal) =>
      if ordinals.contains(ordinal) then
        column match
          case bools: BoolColumn =>
            val values = new Array[Int](bools.length)
            var row = 0
            while row < bools.length do
              values(row) = bools.values(row).toInt
              row += 1
            Int32Column.of(values, bools.validity, bools.length)
          case decimals: DecimalColumn =>
            Int64Column.of(decimals.lows, decimals.validity, decimals.length)
          case other =>
            throw new IllegalStateException(s"window key $ordinal is ${other.logicalType}")
      else column
    }
    val schema = batch.schema.zipWithIndex.map { (kind, ordinal) =>
      if !ordinals.contains(ordinal) then kind
      else
        WideOrderColumns.columnAt(batch, ordinal) match
          case _: BoolColumn => LogicalType.Int32
          case _: DecimalColumn => LogicalType.Int64
          case _ => kind
    }
    new ColumnBatch(schema, columns, batch.length)

  private def restore(
      sorted: ColumnBatch,
      original: ColumnBatch,
      ordinals: Vector[Int],
  ): ColumnBatch =
    val columns = sorted.columns.zipWithIndex.map { (column, ordinal) =>
      if !ordinals.contains(ordinal) then column
      else
        val source = WideOrderColumns.columnAt(original, ordinal)
        (source, column) match
          case (_: BoolColumn, ints: Int32Column) =>
            val values = new Array[Byte](ints.length)
            var row = 0
            while row < ints.length do
              values(row) = if ints.values(row) != 0 then 1.toByte else 0.toByte
              row += 1
            BoolColumn.of(values, ints.validity, ints.length)
          case (decimals: DecimalColumn, longs: Int64Column) =>
            DecimalColumn.trusted(
              decimals.precision,
              decimals.scale,
              longs.values,
              longs.validity,
              longs.length,
            )
          case (before, after) =>
            throw new IllegalStateException(
              s"window key $ordinal was ${before.logicalType} and sorted as ${after.logicalType}",
            )
    }
    new ColumnBatch(original.schema, columns, sorted.length)
