package com.ewoodbury.scarlet.execution

/**
 * Kernel of [[PhysicalOp.Sort]].
 *
 * The shape string is this case name and the child. A wide SQL sort is [[PhysicalOp.WideSort]],
 * not a case here.
 */
private[scarlet] enum SortForm:

  /**
   * Global sort of an int-pair scan. Each source partition is sorted by effective key, then the
   * sorted runs are rank-merged into `defaultShufflePartitions`. A null key orders as zero and
   * stays null. A null value stays null. Ties keep input order. Output kind is
   * [[PhysicalOp.Kind.Pairs]].
   *
   * The ordering tag is [[OrderingTag.Sorted]] with `Seq(0)` and `Seq(true)`. That is ascending by
   * effective key: a null key orders as zero and stays null in the output. The tag is not a claim
   * that column 0 is non-null.
   */
  case SortByIntKey

  /**
   * Global sort of an int-pair scan, of one int-pair project on that scan or filter stack, of one
   * key map on that scan or filter stack, of one key or value filter immediately above that map,
   * or of one int `mapValues` on that scan or filter stack, by effective value descending, then
   * effective key ascending. Neither function is read. The sort orders the published pairs. A null
   * input key stays null, is not passed to the key function, and orders as zero. A null value
   * stays null, is not passed to `mapValues`, and orders as zero. Ties keep input order. `take(n)`
   * is a bounded heap of `n` rows when `n` is below the live row count. When `n` covers every live
   * row, take is the full sort rather than that heap. Collect is the same full order. Output kind
   * is [[PhysicalOp.Kind.Pairs]].
   *
   * The ordering tag is [[OrderingTag.Sorted]] with `Seq(1, 0)` and `Seq(false, true)`.
   */
  case SortByIntValueDesc

  /**
   * Global sort of a long-pair scan. Each source partition is sorted by effective key, then the
   * sorted runs are rank-merged into `defaultShufflePartitions`. A null key orders as zero and
   * stays null. A null value stays null. Ties keep input order. Output kind is
   * [[PhysicalOp.Kind.LongPairs]].
   *
   * The ordering tag is [[OrderingTag.Sorted]] with `Seq(0)` and `Seq(true)`. That is ascending by
   * effective key: a null key orders as zero and stays null in the output. The tag is not a claim
   * that column 0 is non-null. Over the budget, with spill on, each input partition is one sorted
   * run and the runs are merged. One input partition is still sorted in memory. At or under the
   * budget, and whenever spill is off, the in-memory split runs and writes nothing.
   */
  case SortByLongKey

  /**
   * Global sort of a string-pair scan. Each source partition is sorted by effective key, then the
   * sorted runs are rank-merged into `defaultShufflePartitions`. A present key orders by
   * `String.compareTo` (UTF-16 code units). A null key orders as `""` and stays null. Ties keep
   * input order. Output kind is [[PhysicalOp.Kind.StringPairs]]. Over the budget, with spill on,
   * each input partition is one sorted run and the runs are merged. One input partition is still
   * sorted in memory. At or under the budget, and whenever spill is off, the in-memory split runs
   * and writes nothing.
   *
   * The ordering tag is [[OrderingTag.Sorted]] with `Seq(0)` and `Seq(true)`. That is ascending by
   * effective key: a null key orders as `""` and stays null in the output. The tag is not a claim
   * that column 0 is non-null.
   */
  case SortByStringKey

  /**
   * Global sort of published long pairs by effective value descending, then effective key
   * ascending. A null orders as zero and stays null. Ties keep input order. Output kind is
   * [[PhysicalOp.Kind.LongPairs]]. There is no spill. `take` decodes a prefix of this order.
   *
   * The ordering tag is [[OrderingTag.Sorted]] with `Seq(1, 0)` and `Seq(false, true)`.
   */
  case SortByLongValueDesc

  /**
   * Global sort of published string pairs by the int value descending, then the string key
   * ascending. A null key orders as `""` and stays null. A null value orders as zero and stays
   * null. Ties keep input order. Output kind is [[PhysicalOp.Kind.StringPairs]]. There is no
   * spill. `take` decodes a prefix of this order.
   *
   * The ordering tag is [[OrderingTag.Sorted]] with `Seq(1, 0)` and `Seq(false, true)`.
   */
  case SortByStringValueDesc

  /**
   * Global sort of `(Int, Long)` by the int key ascending. A null key orders as zero and stays
   * null. A null long stays null. One filter of the widening lowers. A second map stays on the row
   * path. Output kind is [[PhysicalOp.Kind.Pairs]]. The schema is `[Int32, Int64]`. There is no
   * spill. The ordering tag is ascending on column 0.
   */
  case SortByIntLongKey

  /**
   * Global sort of `(Int, Long)` by the long value descending, then the int key ascending. A null
   * long orders as zero and stays null. A null key orders as zero and stays null. Ties keep input
   * order. Output kind is [[PhysicalOp.Kind.Pairs]]. The schema is `[Int32, Int64]`. There is no
   * spill. `take` is not a separate heap.
   */
  case SortByIntLongValueDesc
