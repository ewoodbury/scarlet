package com.ewoodbury.scarlet.columnar.internal

/**
 * Reads one boxed pair row as a `Tuple2`, or declines.
 *
 * Classification may have selected a pair kind from the first cell. A later `String`, `Tuple3`, or
 * non-`Tuple2` `Product2` used to fail as a `ClassCastException` when an encoder cast the row.
 * This throws [[ColumnarFallback]] so the planner can use the row path. The check belongs in the
 * loop that already reads the row, not a pre-pass.
 */
private[scarlet] object PairRow:

  /**
   * Iterates `values` without a `Tuple2` element cast, so a non-tuple can decline instead of
   * throwing `ClassCastException` on `Iterator.next`.
   */
  def iterator(values: Iterable[?]): Iterator[?] =
    values.iterator

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  def read(row: Any): Tuple2[?, ?] =
    row match
      case pair: Tuple2[?, ?] => pair
      case other =>
        val found = other match
          case null => "null"
          case value => value.asInstanceOf[AnyRef].getClass.getName
        throw new ColumnarFallback(s"columnar pair expected a Tuple2, found $found")
