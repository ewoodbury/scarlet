package com.ewoodbury.scarlet.columnar

/**
 * Count and sum of `Int64` values grouped by an `Int64` key; the rules are [[CountSumCore]]'s.
 * Exchanged with [[HashExchange.partitionAllInt64]]. This is not [[CountSum.byKeyOwned]]: that
 * walk is the int-pair fold, and this kernel reads published long pairs, including an owned scan
 * after encode.
 */
object LongCountSum extends CountSumCore:

  protected def keyType: LogicalType = LogicalType.Int64

  protected def emptyKeys: Column = Int64Column.of(Array.emptyLongArray, Validity.allValid(0), 0)

  private[scarlet] def rows(batch: ColumnBatch, maxRows: Int): Seq[(Long, Int, Long)] =
    decodeRows(batch, maxRows)(ColumnHash.int64At(_, 0))(_.values(_))

  protected def partition(
      combined: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch] =
    HashExchange.partitionAllInt64(combined, keyOrdinal = 0, numPartitions, parallelism)

  protected def partial(batch: ColumnBatch): ColumnBatch =
    if (batch.length == 0) then emptyBatch()
    else
      val keys = ColumnHash.int64At(batch, 0)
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
        ColumnHash.int64At(batch, 0).values,
        ColumnHash.int64At(batch, 1).values,
        ColumnHash.int64At(batch, 2).values,
        batch.length,
      )
      table.compact(schema)

  private def tableFor(rows: Int) =
    new CountSumTable.LongKeys(ColumnHash.tableSize(rows))
