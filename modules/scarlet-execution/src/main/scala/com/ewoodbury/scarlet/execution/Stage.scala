package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.GroupByKey
import com.ewoodbury.scarlet.core.internal.Partition
import com.ewoodbury.scarlet.core.{CancellationToken, MemoryLimitExceededException, QueryOptions}

/**
 * Represents a stage: a sequence of narrow transformations that can be executed together. Each
 * stage operates on partitions independently without requiring shuffles.
 */
private[scarlet] sealed trait Stage[A, B] {
  def execute(partition: Partition[A]): Partition[B]
}

private[scarlet] object Stage {

  /**
   * Refuses a local grouped or sorted working set that exceeds `memoryLimitBytes`. The query's
   * `MemoryAccount` is not visible on a task thread (`WorkerLocals` carries only the options), so
   * the bound is enforced against [[QueryOptions.current]] here, not shared with the query
   * account. An empty input estimates zero and succeeds under any limit. No limit keeps today's
   * behavior.
   */
  private def checkWorkingSet(records: Int, copies: Int): Unit =
    val estimate = records.toLong * 32L * copies.toLong
    QueryOptions.current.memoryLimitBytes.foreach { limit =>
      if estimate > limit then throw new MemoryLimitExceededException(limit, estimate)
    }

  /** A stage that applies a single transformation */
  case class SingleOpStage[A, B](operation: Partition[A] => Partition[B]) extends Stage[A, B] {
    def execute(partition: Partition[A]): Partition[B] = operation(partition)
  }

  /** A stage that chains multiple transformations */
  case class ChainedStage[A, B, C](
      first: Stage[A, B],
      second: Stage[B, C],
  ) extends Stage[A, C] {
    def execute(partition: Partition[A]): Partition[C] =
      second.execute(first.execute(partition))
  }

  /** A stage that transforms the partition's iterator and re-wraps it without materializing. */
  private def fromIterator[A, B](f: Iterator[A] => Iterator[B]): Stage[A, B] =
    SingleOpStage { p => Partition(IterUtil.iterableOf(f(watched(p.data.iterator)))) }

  /**
   * The same rows, with the query's token checked before each one. A function that is slow on
   * every row then stops at the next row, not at the end of the partition. A query without a token
   * or a timeout gets its iterator back.
   */
  private[execution] def watched[A](rows: Iterator[A]): Iterator[A] =
    QueryOptions.current.cancellation.fold(rows)(new Watched(rows, _))

  private final class Watched[A](rows: Iterator[A], token: CancellationToken) extends Iterator[A]:
    def hasNext: Boolean = rows.hasNext
    def next(): A =
      token.throwIfCancelled()
      rows.next()

  // Factory methods for common operations
  def map[A, B](f: A => B): Stage[A, B] = fromIterator(_.map(f))

  def filter[A](predicate: A => Boolean): Stage[A, A] = fromIterator(_.filter(predicate))

  def flatMap[A, B](f: A => IterableOnce[B]): Stage[A, B] =
    fromIterator(_.flatMap(a => f(a).iterator))

  /**
   * Partition-level transform using iterators to avoid unnecessary materialization.
   */
  def mapPartitions[A, B](f: Iterator[A] => Iterator[B]): Stage[A, B] = fromIterator(f)

  private final case class CanonicalDouble(bits: Long)
  private final case class CanonicalFloat(bits: Int)

  /** One canonical key per element: all NaNs join and `-0.0` joins `0.0`. */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private[execution] def distinctKey(value: Any): Any = value match
    case d: java.lang.Double =>
      val raw = d.doubleValue()
      CanonicalDouble(java.lang.Double.doubleToLongBits(if raw == 0.0 then 0.0 else raw))
    case f: java.lang.Float =>
      val raw = f.floatValue()
      CanonicalFloat(java.lang.Float.floatToIntBits(if raw == 0.0f then 0.0f else raw))
    case other => other

  /**
   * Local distinct of one partition. Global distinct hash-shuffles by the element first, then runs
   * this on each shuffle partition. The view stays stable across traversals of the same partition.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  def distinct[A]: Stage[A, A] = fromIterator(_.distinctBy(distinctKey))

  // Key-value operations
  def keys[K, V]: Stage[(K, V), K] = fromIterator(_.map(_._1))

  def values[K, V]: Stage[(K, V), V] = fromIterator(_.map(_._2))

  def mapValues[K, V, B](f: V => B): Stage[(K, V), (K, B)] =
    fromIterator(_.map { case (k, v) => (k, f(v)) })

  /**
   * Maps an int key. `productElement` reads a null key without unboxing it. The function is not
   * called for that row, and the value is left as stored.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  def mapIntKey(f: Int => Int): Stage[(Any, Any), (Any, Any)] =
    fromIterator {
      _.map { row =>
        val product = row.asInstanceOf[Product]
        product.productElement(0) match {
          case null => row
          case present =>
            Tuple2(Int.box(f(present.asInstanceOf[Int])), product.productElement(1))
              .asInstanceOf[(Any, Any)]
        }
      }
    }

  def filterKeys[K, V](predicate: K => Boolean): Stage[(K, V), (K, V)] =
    fromIterator(_.filter { case (k, _) => predicate(k) })

  def filterValues[K, V](predicate: V => Boolean): Stage[(K, V), (K, V)] =
    fromIterator(_.filter { case (_, v) => predicate(v) })

  def flatMapValues[K, V, B](f: V => IterableOnce[B]): Stage[(K, V), (K, B)] =
    fromIterator(_.flatMap { case (k, v) => f(v).iterator.map(b => (k, b)) })

  /**
   * Local keyed groupBy on a single partition. Used for shuffle-bypass groupByKey and as the
   * per-partition operator of a groupByKey shuffle stage (input is already key-partitioned). A
   * null key is dropped before grouping. `groupMap` is a single pass; value order inside each
   * group follows input order.
   */
  def groupByKeyLocal[K, V]: Stage[(K, V), (K, Iterable[V])] = {
    SingleOpStage { p =>
      checkWorkingSet(p.data.size, 2)
      val grouped = NullKeys.drop(p.data).groupMap(_._1)(_._2).toSeq
      GroupByKey.noteValueLists(grouped.size)
      Partition(grouped)
    }
  }

  /**
   * Local keyed count on a single partition. Used for shuffle-bypass countByKey and as the
   * per-partition operator of a countByKey shuffle stage (input is already key-partitioned). A
   * null key is dropped. The value is not read, so a null value still counts. The count is an
   * `Int` and wraps on overflow.
   */
  def countByKeyLocal[K, V]: Stage[(K, V), (K, Int)] = {
    SingleOpStage { p =>
      checkWorkingSet(p.data.size, 2)
      Partition(
        NullKeys
          .drop(p.data)
          .groupMapReduce(_._1)((_: (K, V)) => 1)((left, right) => left + right)
          .toSeq,
      )
    }
  }

  /**
   * Local count and sum on a single partition. A null key is dropped. A null value is counted and
   * not added. The count is an `Int` and wraps. Used for shuffle-bypass and as the per-partition
   * operator of a count-sum shuffle stage. The pair family follows the data: the first present key
   * witnesses it, a `java.lang.String` key folds `(String, Int)`, a `java.lang.Long` key folds
   * `(Long, Long)`, an `java.lang.Integer` key with a `java.lang.Long` value folds `(Int, Long)`,
   * any other present pair folds `(Int, Int)`, and a partition with no present key folds nothing.
   */
  def countSumByKeyLocal: Stage[(Any, Any), Product] = {
    SingleOpStage { p =>
      val rows = p.data
      val folded: Seq[Product] =
        if CountSumRows.witnessesStrings(rows) then CountSumRows.strings(rows)
        else if CountSumRows.witnessesLongs(rows) then CountSumRows.longs(rows)
        else if CountSumRows.witnessesLongValues(rows) then CountSumRows.intLongs(rows)
        else CountSumRows.of(rows)
      Partition(folded)
    }
  }

  /**
   * Local min or max on a single partition. A null key is dropped. A null value is skipped. A key
   * whose values are all null emits no row. Used for shuffle-bypass and as the per-partition
   * operator of an extremum shuffle stage.
   */
  def extremumByKeyLocal(minimum: Boolean): Stage[(Any, Any), (Int, Int)] = {
    SingleOpStage { p =>
      Partition(ExtremumRows.of(p.data, minimum))
    }
  }

  /**
   * Local keyed reduce on a single partition. Used for shuffle-bypass reduceByKey and as the
   * per-partition operator of a reduceByKey shuffle stage (input is already key-partitioned). A
   * null key is dropped before reducing. `groupMapReduce` is a single pass; a key with one value
   * is returned unchanged.
   */
  def reduceByKeyLocal[K, V](op: (V, V) => V): Stage[(K, V), (K, V)] = {
    SingleOpStage { p =>
      checkWorkingSet(p.data.size, 2)
      Partition(NullKeys.drop(p.data).groupMapReduce(_._1)(_._2)(op).toSeq)
    }
  }

  /**
   * Local sort of a range-partitioned `(sortKey, element)` partition, emitting elements in sort
   * key order. Used by the sortBy shuffle stage; concatenating these partitions in index order
   * yields a globally ordered result.
   */
  def sortLocal[S, A](ordering: Ordering[S]): Stage[(S, A), A] = {
    SingleOpStage { p =>
      checkWorkingSet(p.data.size, 2)
      Partition(p.data.toSeq.sortBy(_._1)(using ordering).map(_._2))
    }
  }

  /**
   * Identity operation that returns the input partition unchanged. Used for bypassed operations
   * that don't need to transform the data.
   */
  def identity[A]: Stage[A, A] = {
    SingleOpStage { p => p }
  }
}
