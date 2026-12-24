package com.ewoodbury.scarlet.api

import java.lang.invoke.MethodHandles

import scala.annotation.static
import scala.deriving.Mirror

import com.ewoodbury.scarlet.api.internal.DatasetHandles
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * A lazy, immutable collection. Operations build up a Plan, execution is deferred until an action
 * is called.
 *
 * This is the primary user-facing API for Scarlet, providing familiar transformation and action
 * operations for in-process data processing on a single node.
 *
 * @param plan
 *   The logical plan defining how to compute this collection.
 * @tparam A
 *   The type of elements in the collection.
 */
final class Dataset[A] private (private val plan: Plan[A])
    extends DatasetSorts[A],
      DatasetJoins[A],
      DatasetActions[A]:

  // --- Helper to view the plan ---
  override def toString: String =
    val linked = Dataset.ready
    if linked then s"Dataset(plan = $plan)"
    else
      val created = Dataset.make(plan)
      val _ = Dataset.read(created)
      s"Dataset(plan = $plan)"

  override def equals(other: Any): Boolean = other match
    case that: Dataset[?] => plan == that.plan
    case _ => false

  override def hashCode: Int = plan.hashCode

  // --- Basic Transformations ---

  /**
   * Transformation: Applies a mapping function lazily. Returns a new Dataset representing the
   * result of the map. Does not trigger computation.
   */
  def map[B](f: A => B): Dataset[B] =
    val kind = columnOfMap(f)
    val in = elementWitness[A](kind, mapped = kind.nonEmpty)
    val out = elementWitness[B](kind, mapped = kind.nonEmpty)
    new Dataset(ElemChain.map(this.plan, f)(using in, out).getOrElse(Plan.MapOp(this.plan, f)))

  /**
   * Transformation: Applies a filter predicate lazily. Returns a new Dataset representing the
   * filtered result. Does not trigger computation.
   */
  def filter(p: A => Boolean): Dataset[A] =
    val kind = columnOfPredicate(p)
    val in = elementWitness[A](kind, mapped = false, predicated = kind.nonEmpty)
    new Dataset(ElemChain.filter(this.plan, p)(using in).getOrElse(Plan.FilterOp(this.plan, p)))

  /**
   * The column kind `function` specialises, or none when it stays on the row path. The same
   * signatures [[ElemKind]] accepts. Chosen from the closure so [[map]] does not take an
   * [[ElemKind]].
   */
  private def columnOfMap(function: AnyRef): Option[ColumnKind] =
    if FunctionWitness.declaredSignature(
        function,
        "apply$mcII$sp",
        classOf[Int],
        classOf[Int],
        allowBridge = false,
      )
    then Some(ColumnKind.Int32)
    else if FunctionWitness.declaredSignature(
        function,
        "apply$mcJJ$sp",
        classOf[Long],
        classOf[Long],
        allowBridge = false,
      )
    then Some(ColumnKind.Int64)
    else if FunctionWitness.declaredSignature(
        function,
        "apply$mcDD$sp",
        classOf[Double],
        classOf[Double],
        allowBridge = false,
      )
    then Some(ColumnKind.Float64)
    else if FunctionWitness.declaredSignature(
        function,
        "apply",
        classOf[String],
        classOf[String],
        allowBridge = true,
      )
    then Some(ColumnKind.Utf8)
    else None

  /** Like [[columnOfMap]] for a predicate. A string predicate returns boxed `Boolean`. */
  private def columnOfPredicate(function: AnyRef): Option[ColumnKind] =
    if FunctionWitness.declaredSignature(
        function,
        "apply$mcZI$sp",
        classOf[Int],
        classOf[Boolean],
        allowBridge = false,
      )
    then Some(ColumnKind.Int32)
    else if FunctionWitness.declaredSignature(
        function,
        "apply$mcZJ$sp",
        classOf[Long],
        classOf[Boolean],
        allowBridge = false,
      )
    then Some(ColumnKind.Int64)
    else if FunctionWitness.declaredSignature(
        function,
        "apply$mcZD$sp",
        classOf[Double],
        classOf[Boolean],
        allowBridge = false,
      )
    then Some(ColumnKind.Float64)
    else if FunctionWitness.declaredSignature(
        function,
        "apply",
        classOf[String],
        classOf[java.lang.Boolean],
        allowBridge = true,
      )
    then Some(ColumnKind.Utf8)
    else None

  /** A witness whose answers are already decided, so the chain sees the closure's kind. */
  private def elementWitness[T](
      kind: Option[ColumnKind],
      mapped: Boolean,
      predicated: Boolean = false,
  ): ElemKind[T] =
    new ElemKind[T]:
      def column: Option[ColumnKind] = kind
      def declaresMap(function: Any): Boolean = mapped
      def declaresPredicate(function: Any): Boolean = predicated

  /**
   * Transformation: Applies a flatMap function lazily. Returns a new Dataset representing the
   * result of the flatMap. Does not trigger computation.
   */
  def flatMap[B](f: A => IterableOnce[B]): Dataset[B] =
    new Dataset(Plan.FlatMapOp(this.plan, f))

  /**
   * Transformation: Returns a new Dataset with one copy of each element. A value that appears in
   * two partitions is kept once. Does not trigger computation.
   */
  def distinct(): Dataset[A] =
    new Dataset(TypedDistinct.plan(this.plan))

  /**
   * Transformation: Returns a new Dataset with the elements of two collections. Does not trigger
   * computation.
   */
  def union(other: Dataset[A]): Dataset[A] =
    new Dataset(TypedSet.union(this.plan, other.plan))

  /**
   * Transformation: Returns a new Dataset with left rows that also appear in `other`. Distinct
   * keeps the first copy. `all` keeps one copy per matching pair. A null cell compares equal. Does
   * not trigger computation.
   */
  def intersect(other: Dataset[A], all: Boolean = false): Dataset[A] =
    new Dataset(TypedSet.intersect(this.plan, other.plan, all))

  /**
   * Transformation: Returns a new Dataset with left rows that do not appear in `other`. Distinct
   * keeps the first copy. `all` subtracts multiplicities. A null cell compares equal. Does not
   * trigger computation.
   */
  def except(other: Dataset[A], all: Boolean = false): Dataset[A] =
    new Dataset(TypedSet.except(this.plan, other.plan, all))

  /**
   * Transformation: Reduces values by key using the provided function, requiring a shuffle
   * operation. Returns a new Dataset representing the reduced data. Does not trigger computation.
   *
   * `op` must be associative and commutative. Scarlet may combine values within each mapper
   * partition before the shuffle and again after; applying `op` in a different grouping must not
   * change the result. A null key is dropped and is not reduced.
   */
  def reduceByKey[K, V](using
      ev: A =:= (K, V),
  )(op: (V, V) => V): Dataset[(K, V)] =
    new Dataset(TypedAggregate.reduce(DatasetErasure.kvPlan(plan), op))

end Dataset

// Companion object for creating a Dataset from a source

object Dataset:

  /** Installed from this class so the JVM constructor and plan stay private. */
  @static private def make[A](plan: Plan[A]): Dataset[A] = new Dataset(plan)

  @static private def read[A](dataset: Dataset[A]): Plan[A] = dataset.plan

  @static private val ready: Boolean =
    val lookup = MethodHandles.lookup()
    DatasetHook.install(lookup)
    DatasetHandles.install(lookup)
    true

  /**
   * One partition of `data`, in input order. Empty input is one empty partition. The same default
   * the readers use.
   */
  def from[A](data: Iterable[A]): Dataset[A] =
    DatasetSource.fromIterable(data, 1)

  /**
   * One partition copied from a primitive `Int` array. The caller's array is not retained, and the
   * partition array is not publicly mutable.
   */
  def ofInts(values: Array[Int]): Dataset[Int] =
    DatasetSource.ofInts(values, 1)

  /**
   * One partition copied from a primitive `Long` array. The caller's array is not retained, and
   * the partition array is not publicly mutable.
   */
  def ofLongs(values: Array[Long]): Dataset[Long] =
    DatasetSource.ofLongs(values, 1)

  /**
   * One partition copied from a primitive `Boolean` array. The caller's array is not retained, and
   * the partition array is not publicly mutable.
   */
  def ofBools(values: Array[Boolean]): Dataset[Boolean] =
    DatasetSource.ofBools(values, 1)

  /**
   * One partition copied from a `String` array. The caller's array is not retained, and the
   * partition array is not publicly mutable. An empty array keeps the string source. [[from]] on
   * an `Iterable[String]` does not.
   */
  def ofStrings(values: Array[String]): Dataset[String] =
    DatasetSource.ofStrings(values, 1)

  /**
   * One partition copied from a primitive `Double` array. The caller's array is not retained, and
   * the partition array is not publicly mutable.
   */
  def ofDoubles(values: Array[Double]): Dataset[Double] =
    DatasetSource.ofDoubles(values, 1)

  /**
   * One partition copied from a primitive `Float` array. The caller's array is not retained, and
   * the partition array is not publicly mutable.
   */
  def ofFloats(values: Array[Float]): Dataset[Float] =
    DatasetSource.ofFloats(values, 1)

  /**
   * One partition copied from primitive `(Int, Int)` keys and values. The partition does not
   * expose those arrays.
   */
  def ofIntPairs(keys: Array[Int], values: Array[Int]): Dataset[(Int, Int)] =
    DatasetSource.ofIntPairs(keys, values, 1)

  /**
   * A table of case-class values. Columns are the fields of `A`, in declaration order, including
   * when `values` is empty. `Option` fields are nullable. A null collection is refused. A null
   * element is refused. A null anywhere else, or a field type this bridge does not map, is refused
   * and the message names the field.
   */
  inline def fromRecords[A <: Product](
      values: Iterable[A],
  )(using Mirror.ProductOf[A]): Dataset[Row] =
    Products.fromRecords(values)

  /**
   * A table built from copying [[Column]] factories, in one partition. Each partition is a slice
   * of the same schema, including an empty slice. The caller's arrays are copied and are not
   * retained.
   */
  def fromColumns(columns: Vector[Column]): Dataset[Row] =
    DatasetSource.ofColumns(columns.map(column => ColumnBridge.input(column)), 1)

  /**
   * A lazy scan of `source`. Rows are read when an action runs, not when this collection is built.
   * The engine closes the scan on every exit. Projection and limit are pushed when the plan
   * allows.
   */
  def fromSource(source: TableSource): Dataset[Row] =
    DatasetBridge.make(Plan.TableScan(source))

  /**
   * One partition copied from primitive `(Long, Long)` keys and values. The partition does not
   * expose those arrays. An empty pair of arrays keeps the long-pair source.
   */
  def ofLongPairs(keys: Array[Long], values: Array[Long]): Dataset[(Long, Long)] =
    DatasetSource.ofLongPairs(keys, values, 1)

end Dataset
