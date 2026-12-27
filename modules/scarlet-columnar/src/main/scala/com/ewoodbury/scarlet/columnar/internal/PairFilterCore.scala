package com.ewoodbury.scarlet.columnar.internal

/**
 * The pair validation and output publishing [[PairKernel.filter]], [[LongPairKernel.filter]], and
 * [[IntLongRow.filter]] share. The scan loops stay in the kind, monomorphic, with the predicate
 * called through the kind's own trait.
 */
private[scarlet] abstract class PairFilterCore[KeyCol <: Column, ValueCol <: Column, K, V]:

  private[scarlet] inline def keyAt(batch: ColumnBatch, ordinal: Int): KeyCol

  private[scarlet] inline def valueAt(batch: ColumnBatch, ordinal: Int): ValueCol

  /** The output column for `values` under `present`, sized to `length` rows. */
  private[scarlet] inline def keyColumn(values: Array[K], present: Validity, length: Int): Column

  /** The output column for `values` under `present`, sized to `length` rows. */
  private[scarlet] inline def valueColumn(values: Array[V], present: Validity, length: Int): Column

  /**
   * The two pair columns, checked for a pair schema, equal length, and an in-bounds range. `label`
   * words the column-count refusal, e.g. `pair`, `long pair`, `int-long row`.
   */
  private[columnar] inline def checkedPair(
      batch: ColumnBatch,
      start: Int,
      length: Int,
      label: String,
  ): (KeyCol, ValueCol) =
    require(
      batch.columns.length == 2,
      s"$label filter expected 2 columns, got ${batch.columns.length}",
    )
    val keys = keyAt(batch, 0)
    val values = valueAt(batch, 1)
    require(keys.length == values.length, "key and value columns differ in length")
    Ranges.check(start, length, keys.length)
    (keys, values)

  /** Publishes the survivors as a prefix-valid batch of the same width. */
  private[columnar] inline def publish(
      schema: IndexedSeq[LogicalType],
      outKeys: Array[K],
      outValues: Array[V],
      capacity: Int,
      written: Int,
  ): ColumnBatch =
    val present = Validity.prefixValid(capacity, written)
    new ColumnBatch(
      schema,
      Vector(
        keyColumn(outKeys, present, written),
        valueColumn(outValues, present, written),
      ),
      written,
    )
