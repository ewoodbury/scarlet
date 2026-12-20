package com.ewoodbury.scarlet.api

import com.ewoodbury.scarlet.core.*

/**
 * Actions and introspection for [[DistCollection]]. Mixed into [[DistCollection]]; not a public
 * type. Actions on a collection returned by `Sql.run` with per-query options run under those
 * options unless the action is given its own, which override.
 */
private[scarlet] trait DistCollectionActions[A]:
  self: DistCollection[A] =>

  /**
   * Runs `body` under the options retained for this collection's plan, when any are retained. The
   * entry points that take explicit options never call this, so those options win.
   */
  private def withRetainedOptions[A](body: => A): A =
    RetainedQueryOptions.find(this.plan) match
      case Some(options) => QueryOptions.using(options)(body)
      case None => body

  // --- Actions ---

  /**
   * Action: Executes the plan and returns the results as a single local Iterable. This triggers
   * the computation using the registered ExecutionService.
   */
  def collect(): Iterable[A] =
    withRetainedOptions(DistCollectionService.get.execute(this.plan))

  /**
   * Action: like [[collect]], but the action runs under per-query `options` — a memory limit,
   * spill caps, a timeout, and a cooperative cancellation token. The options apply to this action
   * only and never mutate the process conf; workers inherit them.
   */
  def collect(options: QueryOptions): Iterable[A] =
    QueryOptions.using(options)(DistCollectionService.get.execute(this.plan))

  /**
   * Action: like [[collect]], but returns one public [[com.ewoodbury.scarlet.core.ColumnarBatch]]
   * per result partition. Each batch is a read-only columnar view with the same schema, nulls, and
   * row order as [[collect]]. A partition produced on the row path is packed into columns without
   * changing its rows.
   */
  def collectColumns()(using ev: A =:= WideRow): Vector[ColumnarBatch] =
    withRetainedOptions(columnarBatches)

  /**
   * Action: like [[collectColumns]], with per-query `options` applied to the run the same way
   * [[collect(options)]] applies them. Explicit options override options retained from SQL.
   */
  def collectColumns(options: QueryOptions)(using ev: A =:= WideRow): Vector[ColumnarBatch] =
    QueryOptions.using(options)(columnarBatches)

  /**
   * Action: like [[collectColumns]], but returns a closeable
   * [[com.ewoodbury.scarlet.core.ColumnarCursor]] over the batches. The query runs when this
   * method is called; the cursor releases its state on its `close` method, at the end, and on
   * error. Close it early with `try`/`finally` when stopping before the end.
   */
  def openColumns()(using ev: A =:= WideRow): ColumnarCursor =
    new BatchedColumnarCursor(withRetainedOptions(columnarBatches))

  /**
   * Action: like [[openColumns]], with per-query `options` applied to the run the same way
   * [[collect(options)]] applies them.
   */
  def openColumns(options: QueryOptions)(using ev: A =:= WideRow): ColumnarCursor =
    QueryOptions.using(options)(new BatchedColumnarCursor(columnarBatches))

  private def columnarBatches(using ev: A =:= WideRow): Vector[ColumnarBatch] =
    DistCollectionColumnar.batches(
      DistCollectionService.get.executePartitions(this.plan),
      WideFields.known(this.plan).getOrElse(Vector.empty[ColumnField]),
      ev,
    )

  /**
   * Action: Executes the plan and returns the count of elements. This triggers computation. A
   * columnar plan counts column lengths and does not build a `Seq`.
   */
  def count(): Long =
    withRetainedOptions(DistCollectionService.get.count(this.plan))

  /** Action: like [[count]], but the action runs under per-query `options`. */
  def count(options: QueryOptions): Long =
    QueryOptions.using(options)(DistCollectionService.get.count(this.plan))

  /**
   * Introspection: Returns the stable, readable description of what this collection will run — the
   * plan, and the path the planner chooses for it (columnar with its physical operator tree, or
   * row fallback with the refusal reason). This executes nothing: no action runs and no user
   * function is called.
   */
  def explain(): String =
    DistCollectionService.get.explain(this.plan)

  /**
   * Action: like [[collect]], but returns the rows together with the metrics of the run that
   * produced them. The run gets its own metrics sink, so concurrent measured actions never mix
   * numbers.
   */
  def collectMeasured(): Measured[Iterable[A]] =
    withRetainedOptions(DistCollectionService.get.collectMeasured(this.plan))

  /**
   * Action: like [[count]], but returns the count together with the metrics of the run. The action
   * returns a scalar, so `outputRows` is `None`.
   */
  def countMeasured(): Measured[Long] =
    withRetainedOptions(DistCollectionService.get.countMeasured(this.plan))

  /**
   * Action: Sums an `Int` collection as a `Long`, a `Long` collection as a `Long`, or a `Double`
   * collection as a `Double`. Empty input returns zero. An `Int` sum does not wrap. A `Long` sum
   * wraps. A columnar plan adds the finished column and does not build a `Seq`.
   */
  def sum[R](using result: DistCollection.SumOf[A, R]): R =
    withRetainedOptions(result(this.plan))

  /**
   * Action: Sums `(Int, Int)` values by key as a `Long` and folds those group sums into one
   * `Long`. Empty input returns zero. A null component drops the row before a preceding filter or
   * pair map. Any other cell type fails. The total does not wrap at `Int`. A source of int pairs
   * runs the wide kernel and does not build a `Seq`. A preceding `filter`, `filterKeys`,
   * `filterValues`, or pair `map` runs inside that scan and does not build the filtered or
   * projected pairs. Primitive source descriptors provide the type for empty sources. Any other
   * shape sums through the row engine. `reduceByKey` still applies its `(Int, Int) => Int`
   * operator.
   */
  def groupedSum(using ev: A =:= (Int, Int)): Long =
    withRetainedOptions(DistCollectionService.get.groupedSum(DistCollectionErasure.kvPlan(plan)))

  /**
   * Action: Executes the plan and returns the first n elements. This triggers computation.
   */
  def take(n: Int): List[A] =
    withRetainedOptions(DistCollectionService.get.take(this.plan, n)).toList

  /**
   * Action: Executes the plan and returns the first element. This triggers computation.
   */
  def first(): A =
    take(1).headOption.getOrElse(throw new NoSuchElementException("Collection is empty"))

  /**
   * Action: Executes the plan and reduces all elements using the given function. This triggers
   * computation.
   */
  def reduce(op: (A, A) => A): A =
    collect().reduceOption(op).getOrElse(throw new NoSuchElementException("Collection is empty"))

  /**
   * Action: Executes the plan and folds all elements using the given initial value and function.
   * This triggers computation.
   */
  def fold(initial: A)(op: (A, A) => A): A = collect().fold(initial)(op)

  /**
   * Action: Executes the plan and aggregates the elements using the given functions. This triggers
   * computation. `seqOp` is applied per partition starting from `zero`; `combOp` combines the
   * per-partition accumulators. Empty input returns `zero` without invoking either function.
   */
  def aggregate[B](zero: B)(seqOp: (B, A) => B, combOp: (B, B) => B): B = {
    val partitions = withRetainedOptions(DistCollectionService.get.executePartitions(this.plan))
    if (partitions.forall(_.data.isEmpty)) zero
    else
      partitions
        .map(partition => partition.data.foldLeft(zero)(seqOp))
        .reduceOption(combOp)
        .getOrElse(zero)
  }

  /**
   * Action: Executes the plan and applies the given function to each element. This triggers
   * computation.
   */
  def foreach(f: A => Unit): Unit = collect().foreach(f)
