package com.ewoodbury.scarlet.columnar.internal

/**
 * The shared output build for `Int32` key / `Int64` value joins on both sides.
 *
 * Used by [[IntLongHashOuter]] and [[IntLongSortMerge]]; the two kernels differ in how they pick
 * matching rows, not in how they publish them. Output is `(key, left, right)`.
 */
private[scarlet] object IntLongPublish:

  private[scarlet] def publish(
      keys: Array[Int],
      leftValues: Array[Long],
      rightValues: Array[Long],
      keyWords: Array[Long],
      leftWords: Array[Long],
      rightWords: Array[Long],
      leftAbs: Array[Long],
      rightAbs: Array[Long],
      capacity: Int,
      rows: Int,
  ): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int64, LogicalType.Int64),
      Vector(
        Int32Column.of(keys, Validity.fromWords(keyWords, capacity), rows),
        valueColumn(leftValues, leftWords, leftAbs, capacity, rows),
        valueColumn(rightValues, rightWords, rightAbs, capacity, rows),
      ),
      rows,
    )

  private[scarlet] def valueColumn(
      values: Array[Long],
      words: Array[Long],
      absence: Array[Long],
      capacity: Int,
      rows: Int,
  ): Int64Column =
    val validity = Validity.fromWords(words, capacity)
    if (Validity.anySet(absence, rows)) then
      Int64Column.withAbsence(values, validity, Validity.fromWords(absence, capacity), rows)
    else Int64Column.of(values, validity, rows)
