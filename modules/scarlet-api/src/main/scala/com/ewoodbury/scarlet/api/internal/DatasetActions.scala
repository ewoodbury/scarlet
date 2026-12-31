package com.ewoodbury.scarlet.api.internal

import scala.compiletime.{erasedValue, summonInline}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetSum
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{BatchedColumnarCursor, Plan, WideFields}

/**
 * Actions and introspection for [[Dataset]]. Mixed into [[Dataset]]; not a public type. Actions on
 * a collection returned by `Sql.run` with per-query options run under those options unless the
 * action is given its own, which override.
 */
private[scarlet] trait DatasetActions[A]:
  self: Dataset[A] =>

  /**
   * Runs `body` under the options retained for this collection's plan, when any are retained. The
   * entry points that take explicit options never call this, so those options win.
   */
  private def withRetainedOptions[A](body: => A): A =
    RetainedQueryOptions.find(DatasetHandles.plan(this)) match
      case Some(bound) => QueryOptions.using(bound)(body)
      case None => body

  // --- Actions ---

  /**
   * Action: Executes the plan and returns the results as a single local Iterable. This triggers
   * the computation using the registered ExecutionService.
   */
  def collect(): Iterable[A] =
    withRetainedOptions(DatasetService.get.execute(DatasetHandles.plan(this)))

  /**
   * Action: like [[collect]], but the action runs under per-query `options` — a memory limit,
   * spill caps, a timeout, and a cooperative cancellation token. The options apply to this action
   * only and never mutate the process conf; workers inherit them.
   */
  def collect(options: QueryOptions): Iterable[A] =
    QueryOptions.using(options)(DatasetService.get.execute(DatasetHandles.plan(this)))

  /**
   * Action: like [[collect]], but returns one public [[com.ewoodbury.scarlet.core.ColumnarBatch]]
   * per result partition. Each batch is a read-only columnar view with the same schema, nulls, and
   * row order as [[collect]]. A partition produced on the row path is packed into columns without
   * changing its rows.
   */
  def collectColumns()(using ev: A =:= Row): Vector[ColumnarBatch] =
    withRetainedOptions(columnarBatches)

  /**
   * Action: like [[collectColumns]], with per-query `options` applied to the run the same way
   * [[collect(options)]] applies them. Explicit options override options retained from SQL.
   */
  def collectColumns(options: QueryOptions)(using ev: A =:= Row): Vector[ColumnarBatch] =
    QueryOptions.using(options)(columnarBatches)

  /**
   * Action: like [[collectColumns]], but returns a closeable
   * [[com.ewoodbury.scarlet.core.ColumnarCursor]] over the batches. The query runs when this
   * method is called; the cursor releases its state on its `close` method, at the end, and on
   * error. Close it early with `try`/`finally` when stopping before the end.
   */
  def openColumns()(using ev: A =:= Row): ColumnarCursor =
    new BatchedColumnarCursor(withRetainedOptions(columnarBatches))

  /**
   * Action: like [[openColumns]], with per-query `options` applied to the run the same way
   * [[collect(options)]] applies them.
   */
  def openColumns(options: QueryOptions)(using ev: A =:= Row): ColumnarCursor =
    QueryOptions.using(options)(new BatchedColumnarCursor(columnarBatches))

  private def columnarBatches(using ev: A =:= Row): Vector[ColumnarBatch] =
    val plan = DatasetHandles.plan(this)
    DatasetService.get.executeColumnBatches(DatasetErasure.widePlan(plan)) match
      case Some(batches) => batches
      case None =>
        DatasetColumnar.batches(
          DatasetService.get.executePartitions(plan),
          WideFields.known(plan).getOrElse(Vector.empty[ColumnField]),
          ev,
        )

  /**
   * Action: Executes the plan and returns the count of elements. This triggers computation. A
   * columnar plan counts column lengths and does not build a `Seq`.
   */
  def count(): Long =
    withRetainedOptions(DatasetService.get.count(DatasetHandles.plan(this)))

  /** Action: like [[count]], but the action runs under per-query `options`. */
  def count(options: QueryOptions): Long =
    QueryOptions.using(options)(DatasetService.get.count(DatasetHandles.plan(this)))

  /**
   * Introspection: Returns the stable, readable description of what this collection will run — the
   * plan, and the path the planner chooses for it (columnar with its physical operator tree, or
   * row fallback with the refusal reason). This executes nothing: no action runs and no user
   * function is called.
   */
  def explain(): String =
    DatasetService.get.explain(DatasetHandles.plan(this))

  /**
   * Action: like [[collect]], but returns the rows together with the metrics of the run that
   * produced them. The run gets its own metrics sink, so concurrent measured actions never mix
   * numbers.
   */
  def collectMeasured(): Measured[Iterable[A]] =
    withRetainedOptions(DatasetService.get.collectMeasured(DatasetHandles.plan(this)))

  /**
   * Action: like [[count]], but returns the count together with the metrics of the run. The action
   * returns a scalar, so `outputRows` is `None`.
   */
  def countMeasured(): Measured[Long] =
    withRetainedOptions(DatasetService.get.countMeasured(DatasetHandles.plan(this)))

  /**
   * Sums an `Int` collection as a `Long`. Empty input returns zero. The total does not wrap. A
   * `Long` sum wraps, a `Double` sum is a `Double`, and a `Float` sum is a `Float`. A columnar
   * plan adds the finished column and does not build a `Seq`.
   */
  // Transparent so a concrete element type reduces the result (Int and Long both return Long).
  transparent inline def sum: (A match
    case Int => Long
    case Long => Long
    case Double => Double
    case Float => Float
  ) =
    inline erasedValue[A] match
      case _: Int => sumOf[Int, Long](using summonInline[A =:= Int])
      case _: Long => sumOf[Long, Long](using summonInline[A =:= Long])
      case _: Double => sumOf[Double, Double](using summonInline[A =:= Double])
      case _: Float => sumOf[Float, Float](using summonInline[A =:= Float])

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def sumOf[R, O](using ev: A =:= R)(using sum: DatasetSum[R, O]): O =
    val _ = ev
    withRetainedOptions(sum(DatasetHandles.plan(this).asInstanceOf[Plan[R]]))

  /**
   * Action: Executes the plan and returns the first n elements. This triggers computation.
   */
  def take(n: Int): List[A] =
    withRetainedOptions(DatasetService.get.take(DatasetHandles.plan(this), n)).toList

  /** Action: like [[take]], but the action runs under per-query `options`. */
  def take(n: Int, options: QueryOptions): List[A] =
    QueryOptions.using(options)(DatasetService.get.take(DatasetHandles.plan(this), n)).toList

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
