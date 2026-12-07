package com.ewoodbury.scarlet.columnar

/**
 * Count and sum of `Int32` values grouped by a dictionary string key; the rules are
 * [[CountSumCore]]'s.
 *
 * A null key is a clear validity bit and is not inserted. `""` is a present key. A dictionary code
 * of `0` is not a null. One batch has one dictionary, so a code compared in the table is one
 * string. Codes from two dictionaries are not comparable. [[HashExchange.partitionAllUtf8]] remaps
 * them, and a merge runs only on that concatenated batch.
 */
object StringCountSum extends CountSumCore:

  protected def keyType: LogicalType = LogicalType.Utf8Dict

  protected def emptyKeys: Column =
    DictUtf8Column.of(Array.empty[String], Array.emptyIntArray, Validity.allValid(0), 0)

  private[scarlet] def rows(batch: ColumnBatch, maxRows: Int): Seq[(String, Int, Long)] =
    decodeRows(batch, maxRows)(utf8At(_, 0))((keys, row) => keys.dictionary(keys.codes(row)))

  protected def partition(
      combined: Vector[ColumnBatch],
      numPartitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch] =
    HashExchange.partitionAllUtf8(combined, keyOrdinal = 0, numPartitions, parallelism)

  protected def partial(batch: ColumnBatch): ColumnBatch =
    if (batch.length == 0) then emptyBatch()
    else
      val keys = utf8At(batch, 0)
      val values = ColumnHash.int32At(batch, 1)
      val table = tableOf(keys)
      val codes = keys.codes
      val valueArr = values.values
      scanRows(keys, values)(
        row => table.addPresent(codes(row), valueArr(row).toLong),
        row => table.addMissing(codes(row)),
      )
      table.compact(schema)

  /** The batch is one dictionary. */
  protected def merge(batch: ColumnBatch): ColumnBatch =
    if (batch.length == 0) then emptyBatch()
    else
      val keys = utf8At(batch, 0)
      val table = tableOf(keys)
      table.addPartials(
        keys.codes,
        ColumnHash.int64At(batch, 1).values,
        ColumnHash.int64At(batch, 2).values,
        batch.length,
      )
      table.compact(schema)

  private def utf8At(batch: ColumnBatch, ordinal: Int): DictUtf8Column =
    ColumnKernel.asUtf8(ColumnKernel.columnAt(batch, ordinal), ordinal)

  /** A table sized for `keys` that publishes codes of its dictionary. */
  private def tableOf(keys: DictUtf8Column) =
    new CountSumTable.IntKeys(ColumnHash.tableSize(keys.length), "string", Some(keys.dictionary))
