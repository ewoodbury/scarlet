package com.ewoodbury.scarlet.core.internal

import java.util.IdentityHashMap

import com.ewoodbury.scarlet.core.{Row, TableSource}

/**
 * Represents the logical plan for computing a Dataset. This is a DAG where nodes are operations.
 *
 * @tparam A
 *   The type of elements in the collection represented by this plan node.
 */
private[scarlet] sealed trait Plan[A]

private[scarlet] object Plan {

  /**
   * Type information carried by a source for empty partitions and checked against non-empty data.
   */
  enum SourceDescriptor:
    case Unknown, Ints, Longs, Doubles, Pairs, Strings, Bools, LongPairs, Float32s, Columns

  /**
   * Applies a user function over each input partition using iterators. The function receives an
   * iterator view of the partition elements and returns an iterator of output elements. This is a
   * narrow transformation that preserves partitioning metadata where applicable.
   *
   * @param source
   *   The preceding plan node (producing elements of type A).
   * @param f
   *   The partition-level mapping function operating on iterators.
   * @tparam A
   *   The input element type from the source plan.
   * @tparam B
   *   The output element type.
   */
  final case class MapPartitionsOp[A, B](source: Plan[A], f: Iterator[A] => Iterator[B])
      extends Plan[B]

  /**
   * Repartitions the dataset to exactly `numPartitions` partitions. Implemented as a shuffle in
   * the current engine. This transformation does not imply key-based partitioning.
   *
   * @param source
   *   The preceding plan node.
   * @param numPartitions
   *   Target number of partitions; must be positive.
   * @tparam A
   *   The element type.
   */
  final case class RepartitionOp[A](source: Plan[A], numPartitions: Int) extends Plan[A]

  /**
   * Coalesces the dataset into `numPartitions` partitions. In this initial implementation, this is
   * performed via a shuffle for simplicity and determinism. Future implementations may avoid
   * shuffles when safe.
   *
   * @param source
   *   The preceding plan node.
   * @param numPartitions
   *   Target number of partitions; must be positive and less than or equal to current partitions.
   * @tparam A
   *   The element type.
   */
  final case class CoalesceOp[A](source: Plan[A], numPartitions: Int) extends Plan[A]

  /**
   * Partitions a key-value dataset by key using the runtime's configured partitioner and the
   * specified number of partitions.
   *
   * @param source
   *   The preceding plan node producing `(K, V)` pairs.
   * @param numPartitions
   *   Target number of partitions; must be positive.
   */
  final case class PartitionByOp[K, V](source: Plan[(K, V)], numPartitions: Int)
      extends Plan[(K, V)]

  /**
   * The initial data source. It stores the `Seq[Partition[A]]` it is given and does not copy it.
   * The `Dataset` factories copy record data (`slice` / `fromOwned`) before those partitions are
   * built.
   *
   * @param partitions
   *   The partitions this source stores.
   * @param descriptor
   *   Type information for empty partitions and checks against non-empty data.
   */
  case class Source[A](
      partitions: Seq[Partition[A]],
      descriptor: SourceDescriptor = SourceDescriptor.Unknown,
  ) extends Plan[A]

  /**
   * A lazy [[TableSource]] scan.
   *
   * This is its own node, not a [[Source]] of partitions. A partition iterable would be counted
   * and copied by the row engine before anyone could close it, and projection and limit would
   * already have been lost. Execution opens the cursor once, with the columns and limit the plan
   * can push, reads it batch by batch into the wide path, and closes it on every exit.
   *
   * The schema is [[TableSource.schema]]. Names are unique. An empty schema is refused.
   */
  final case class TableScan(source: TableSource) extends Plan[Row]:
    require(source.schema.nonEmpty, "a table source needs a column")
    require(
      source.schema.map(_.name).distinct.size == source.schema.size,
      "column names must be unique",
    )

  /**
   * Represents a map transformation.
   * @param source
   *   The preceding plan node (producing elements of type I).
   * @param f
   *   The mapping function from I to A.
   * @tparam I
   *   The input element type from the source plan.
   */
  case class MapOp[I, A](source: Plan[I], f: I => A) extends Plan[A]

  /**
   * Represents a filter transformation.
   * @param source
   *   The preceding plan node (producing elements of type A).
   * @param p
   *   The predicate function.
   */
  case class FilterOp[A](source: Plan[A], p: A => Boolean) extends Plan[A]

  /**
   * Represents a flatMap transformation.
   * @param source
   *   The preceding plan node (producing elements of type A).
   * @param f
   *   The flatMap function from A to IterableOnce[B].
   * @tparam B
   *   The type of elements in the resulting Dataset.
   */
  case class FlatMapOp[A, B](source: Plan[A], f: A => IterableOnce[B]) extends Plan[B]

  /**
   * Represents a flatMapValues transformation.
   * @param source
   *   The preceding plan node (producing elements of type (K, V)).
   * @param flatMapFunction
   *   The flatMap function from V to IterableOnce[B].
   * @tparam K
   *   The key type.
   * @tparam V
   *   The value type of the source plan.
   * @tparam B
   *   The type of elements in the resulting Dataset.
   */
  case class FlatMapValuesOp[K, V, B](source: Plan[(K, V)], flatMapFunction: V => IterableOnce[B])
      extends Plan[(K, B)]

  // --- Wide Transformations (require shuffles) ---

  /**
   * Represents a sortBy transformation that requires shuffling data for global ordering.
   * @param source
   *   The preceding plan node (producing elements of type A).
   * @param keyFunc
   *   The function to extract the sort key from each element.
   * @param ordering
   *   The ordering to use for sorting.
   * @tparam A
   *   The element type.
   * @tparam B
   *   The sort key type.
   */
  case class SortByOp[A, B](source: Plan[A], keyFunc: A => B, ordering: Ordering[B])
      extends Plan[A]

  /**
   * Join execution strategies for physical planning.
   */
  enum JoinStrategy {
    case ShuffleHash, SortMerge, Broadcast
  }

  /**
   * Represents a cogroup transformation that groups both datasets by key. A null key is dropped on
   * either side and does not form a group.
   * @param left
   *   The left plan node (producing elements of type (K, V)).
   * @param right
   *   The right plan node (producing elements of type (K, W)).
   * @tparam K
   *   The key type.
   * @tparam V
   *   The left value type.
   * @tparam W
   *   The right value type.
   */
  case class CoGroupOp[K, V, W](left: Plan[(K, V)], right: Plan[(K, W)])
      extends Plan[(K, (Iterable[V], Iterable[W]))]

  /**
   * One relational plan and the scans that feed it, in left-to-right order.
   *
   * This is the wide plan SQL and the column API compile, and the typed element chain once its
   * closures are opaque projects. An empty source list is not executed: a relational tree with no
   * scans has no rows. Execution lowers [[rel]] straight into the stage.
   */
  case class RelOp[A](
      rel: Rel,
      sources: Vector[Plan[?]] = Vector.empty,
      // Per-plan memo of `Optimize.simplify` results by node identity, carried across builder
      // steps so a later step does not re-walk an already-simplified input subtree.
      simplifyCache: IdentityHashMap[Rel, Rel] = new IdentityHashMap[Rel, Rel](),
  ) extends Plan[A]
}
