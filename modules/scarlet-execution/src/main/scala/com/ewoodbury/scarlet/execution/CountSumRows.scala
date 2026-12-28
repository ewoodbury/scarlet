package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}

import scala.collection.mutable.LinkedHashMap

/**
 * Row-path count and sum for one already key-hashed partition.
 *
 * A null key is dropped. A null value increments the count and is not added. The count is an `Int`
 * and wraps. The sum is a `Long`. Key order is first-seen. The value is read through
 * `productElement`, so a null number is not unboxed. An empty string is a present key.
 * `(Int, Int)` and `(String, Int)` widen the value. `(Long, Long)` and `(Int, Long)` add the value
 * as a `Long`. The grouped map is checked against `QueryOptions.current.memoryLimitBytes` as
 * distinct keys grow, at 48 bytes a map entry; an empty input estimates zero. No limit keeps
 * today's behavior.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Equals",
    "org.wartremover.warts.MutableDataStructures",
  ),
)
private[execution] object CountSumRows:

  /** `(Int, Int)`. The value is widened to `Long`. */
  def of(rows: Iterable[(Any, Any)]): Seq[(Int, Int, Long)] =
    counted(rows, _.asInstanceOf[Int], (sum, value) => sum + value.asInstanceOf[Int].toLong)

  /**
   * True when the first present key is a `java.lang.String`: the family is `(String, Int)`, so the
   * key folds as a string and the value as an `Int` widened to the `Long` sum. An empty string is
   * a present key. The scan stops at the first present key and reads no values.
   */
  def witnessesStrings(rows: Iterable[(Any, Any)]): Boolean =
    rows.iterator
      .map(row => row.productElement(0))
      .find(_ != null)
      .exists(_.isInstanceOf[String])

  /**
   * The pair family the first present key witnesses. A `java.lang.Long` key folds `(Long, Long)`;
   * any other present key folds `(Int, Int)`. A partition with no present key folds `(Int, Int)`:
   * every row's key drops, so both adapters emit the same empty output. The scan stops at the
   * first present key and reads no values.
   */
  def witnessesLongs(rows: Iterable[(Any, Any)]): Boolean =
    rows.iterator
      .map(row => row.productElement(0))
      .find(_ != null)
      .exists(_.isInstanceOf[Long])

  /**
   * True when a present-key row carries a `java.lang.Long` value: the family is `(Int, Long)`, so
   * the value folds at 64-bit width. Null values are skipped — a null says nothing about the
   * family — and a partition with no present value folds `(Int, Int)`: every value it has drops
   * from the sum, so both adapters emit the same rows. The scan stops at the first present value.
   */
  def witnessesLongValues(rows: Iterable[(Any, Any)]): Boolean =
    rows.iterator
      .filter(row => row.productElement(0) != null)
      .map(row => row.productElement(1))
      .find(_ != null)
      .exists(_.isInstanceOf[Long])

  /** `(Long, Long)`. The value is already a `Long`. */
  def longs(rows: Iterable[(Any, Any)]): Seq[(Long, Int, Long)] =
    counted(rows, _.asInstanceOf[Long], (sum, value) => sum + value.asInstanceOf[Long])

  /** `(Int, Long)`. The value is already a `Long`. */
  def intLongs(rows: Iterable[(Any, Any)]): Seq[(Int, Int, Long)] =
    counted(rows, _.asInstanceOf[Int], (sum, value) => sum + value.asInstanceOf[Long])

  /** `(String, Int)`. An empty string is a present key. The value is widened to `Long`. */
  def strings(rows: Iterable[(Any, Any)]): Seq[(String, Int, Long)] =
    counted(rows, _.asInstanceOf[String], (sum, value) => sum + value.asInstanceOf[Int].toLong)

  private def counted[K](
      rows: Iterable[(Any, Any)],
      readKey: Any => K,
      add: (Long, Any) => Long,
  ): Seq[(K, Int, Long)] =
    val acc = LinkedHashMap.empty[K, (Int, Long)]
    val iterator = rows.iterator
    while (iterator.hasNext) do
      val product: Product = iterator.next()
      val key = product.productElement(0)
      if (key != null) then
        val value = product.productElement(1)
        val typed = readKey(key)
        if (!acc.contains(typed)) then checkWorkingSet(acc.size + 1)
        val (count, sum) = acc.getOrElse(typed, (0, 0L))
        val nextSum = if (value != null) then add(sum, value) else sum
        acc.update(typed, (count + 1, nextSum))
    acc.iterator.map { case (key, (count, sum)) => (key, count, sum) }.toSeq

  /** Refuses a grouped map of `distinct` entries that exceeds `memoryLimitBytes`. */
  private def checkWorkingSet(distinct: Int): Unit =
    val estimate = distinct.toLong * 48L
    QueryOptions.current.memoryLimitBytes.foreach { limit =>
      if estimate > limit then throw new MemoryLimitExceededException(limit, estimate)
    }
