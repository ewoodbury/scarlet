package com.ewoodbury.scarlet.columnar.internal

/**
 * Whole-row filter of an `(Int32, Int64)` batch.
 *
 * A row drops when either validity bit is clear, and the predicate is not called. That is the
 * int-pair row rule and the long-pair row rule. Survivors stay in input order. The output schema
 * is the input schema. An empty range publishes an empty batch and does not call the predicate.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object IntLongRow extends PairFilterCore[Int32Column, Int64Column, Int, Long]:

  private[scarlet] inline def keyAt(batch: ColumnBatch, ordinal: Int): Int32Column =
    ColumnKernel.asInt32(ColumnKernel.columnAt(batch, ordinal), ordinal)
  private[scarlet] inline def valueAt(batch: ColumnBatch, ordinal: Int): Int64Column =
    ColumnKernel.asInt64(ColumnKernel.columnAt(batch, ordinal), ordinal)
  private[scarlet] inline def keyColumn(
      values: Array[Int],
      present: Validity,
      length: Int,
  ): Column =
    Int32Column.of(values, present, length)
  private[scarlet] inline def valueColumn(
      values: Array[Long],
      present: Validity,
      length: Int,
  ): Column =
    Int64Column.of(values, present, length)

  trait Predicate:
    def apply(key: Int, value: Long): Boolean

  def filter(batch: ColumnBatch, predicate: Predicate): ColumnBatch =
    filter(batch, 0, batch.length, predicate)

  /** Scans `[start, start + length)`. Output columns are sized to the range. */
  def filter(batch: ColumnBatch, start: Int, length: Int, predicate: Predicate): ColumnBatch =
    val (keys, values) = checkedPair(batch, start, length, "int-long row")
    val outKeys = new Array[Int](length)
    val outValues = new Array[Long](length)
    val keyValues = keys.values
    val valueValues = values.values
    val keyWords = keys.validity.words
    val valueWords = values.validity.words
    val end = start + length
    var written = 0
    var row = start
    while (row < end) {
      if (Validity.isSet(keyWords, row) && Validity.isSet(valueWords, row)) then
        val key = keyValues(row)
        val value = valueValues(row)
        if (predicate(key, value)) then
          outKeys(written) = key
          outValues(written) = value
          written += 1
      row += 1
    }
    publish(batch.schema, outKeys, outValues, length, written)
