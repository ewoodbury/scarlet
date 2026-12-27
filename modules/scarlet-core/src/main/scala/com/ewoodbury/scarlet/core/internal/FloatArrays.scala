package com.ewoodbury.scarlet.core.internal

/**
 * Primitive `Float` values for one partition.
 *
 * The iterator yields values for the row path. The array is `private[scarlet]`, so a caller who
 * pattern matches [[Partition.data]] on a public plan cannot mutate a constructed collection. The
 * columnar encoder copies it into a column. The partition stays readable for a later action, so
 * the column does not adopt the array.
 */
private[scarlet] final class FloatArrays private (private[scarlet] val values: Array[Float])
    extends Iterable[Float]:

  override def knownSize: Int = values.length

  override def iterator: Iterator[Float] = new ArrayIterator(values)

private[scarlet] object FloatArrays:

  /** Copies `values`. Later writes to that array do not change this partition. */
  def apply(values: Array[Float]): FloatArrays =
    fromOwned(values.clone())

  /** Owns an array that is already a private copy. The caller must not mutate it. */
  private[scarlet] def fromOwned(values: Array[Float]): FloatArrays =
    new FloatArrays(values)
