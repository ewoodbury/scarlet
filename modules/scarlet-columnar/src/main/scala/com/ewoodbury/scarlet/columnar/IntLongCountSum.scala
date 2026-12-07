package com.ewoodbury.scarlet.columnar

/**
 * Count and sum of `Int64` values grouped by an `Int32` key; the rules are [[CountSumCore]]'s.
 * Exchanged with [[HashExchange.partitionAll]]. This is not [[CountSum.byKeyOwned]]: that walk
 * adds `Int` values, and this kernel reads published `(Int32, Int64)` pairs.
 */
object IntLongCountSum extends CountSumCore:

  protected def keyType: LogicalType = LogicalType.Int32

  protected def emptyKeys: Column = Int32Column.of(Array.emptyIntArray, Validity.allValid(0), 0)

  protected def partition(
      combined: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch] =
    HashExchange.partitionAll(combined, keyOrdinal = 0, numPartitions, parallelism)

  protected def partial(batch: ColumnBatch): ColumnBatch =
    if (batch.length == 0) then emptyBatch()
    else
      val keys = ColumnHash.int32At(batch, 0)
      val values = ColumnHash.int64At(batch, 1)
      val table = tableFor(keys.length)
      val keyArr = keys.values
      val valueArr = values.values
      scanRows(keys, values)(
        row => table.addPresent(keyArr(row), valueArr(row)),
        row => table.addMissing(keyArr(row)),
      )
      table.compact(schema)

  protected def merge(batch: ColumnBatch): ColumnBatch =
    if (batch.length == 0) then emptyBatch()
    else
      val table = tableFor(batch.length)
      table.addPartials(
        ColumnHash.int32At(batch, 0).values,
        ColumnHash.int64At(batch, 1).values,
        ColumnHash.int64At(batch, 2).values,
        batch.length,
      )
      table.compact(schema)

  private def tableFor(rows: Int) =
    new CountSumTable.IntKeys(ColumnHash.tableSize(rows), "int-long", None)
