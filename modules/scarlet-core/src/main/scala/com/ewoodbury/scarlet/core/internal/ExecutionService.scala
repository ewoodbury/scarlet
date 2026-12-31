package com.ewoodbury.scarlet.core.internal

import java.util.concurrent.atomic.AtomicLong

import com.ewoodbury.scarlet.core.{ColumnarBatch, Measured, Row}

/**
 * Service Provider Interface for executing plans. This allows the API module to trigger execution
 * without depending on the execution module.
 */
private[scarlet] trait ExecutionService {

  /**
   * Executes a plan and returns the results.
   */
  def execute[A](plan: Plan[A]): Seq[A]

  /**
   * Consumes a wide-row plan one batch of rows at a time, without collecting the whole result.
   * Each iterator is valid only while `consume` runs, and a caller that stops early lets the rest
   * of the plan be dropped when the call returns. The default materializes the plan through
   * [[execute]] for services that do not stream.
   */
  def foreachRowBatch(plan: Plan[Row])(consume: Iterator[Row] => Unit): Unit =
    consume(execute(plan).iterator)

  /**
   * Executes a plan and returns the results partitioned as the engine produced them. Preserving
   * partition boundaries enables partition-aware actions such as aggregate.
   */
  def executePartitions[A](plan: Plan[A]): Seq[Partition[A]]

  /**
   * Executes a wide row plan into one `WideInput` per output column, without decoding rows. `None`
   * when the plan does not lower to the column executor or a batch shape is unsupported, so the
   * caller can fall back to the row path. Row order follows the executor's output.
   */
  def executeWideInputs(plan: Plan[Row]): Option[Vector[WideInput]] = None

  /**
   * Executes a wide row plan into public columnar batches without decoding rows. `None` when the
   * plan does not lower to the column executor, so the caller can fall back to the row path. The
   * batches keep the executor's partition order, row order, and schema.
   */
  def executeColumnBatches(plan: Plan[Row]): Option[Vector[ColumnarBatch]] = None

  /**
   * Executes a plan and returns the count of results.
   */
  def count[A](plan: Plan[A]): Long

  /**
   * Sums an `Int` plan as a `Long`. Does not wrap. Empty input returns zero.
   */
  def sumInt(plan: Plan[Int]): Long

  /**
   * Sums a `Long` plan. Wraps. Empty input returns zero.
   */
  def sumLong(plan: Plan[Long]): Long

  /**
   * Sums one long column of a wide row. A null slot contributes nothing. The total wraps. Empty
   * input returns zero.
   */
  def sumWideLong(plan: Plan[Row], ordinal: Int): Long

  /**
   * Minimum of one int column of a wide row. A null slot contributes nothing. An empty column, or
   * a column of only nulls, returns zero.
   */
  def minWideInt(plan: Plan[Row], ordinal: Int): Int

  /** Maximum of one int column. The empty rule matches [[minWideInt]]. */
  def maxWideInt(plan: Plan[Row], ordinal: Int): Int

  /** Minimum of one long column. The empty rule matches [[minWideInt]]. */
  def minWideLong(plan: Plan[Row], ordinal: Int): Long

  /** Maximum of one long column. The empty rule matches [[minWideInt]]. */
  def maxWideLong(plan: Plan[Row], ordinal: Int): Long

  /**
   * Exact distinct count of one int, long, or string column. A null slot contributes nothing. An
   * empty string counts. Empty input, and a column of only nulls, return zero.
   */
  def countWideDistinct(plan: Plan[Row], ordinal: Int): Long

  /**
   * Sums a `Double` plan. Empty input returns zero.
   */
  def sumDouble(plan: Plan[Double]): Double

  /**
   * Sums a `Float` plan. Empty input returns zero. The total is a `Float`.
   */
  def sumFloat(plan: Plan[Float]): Float

  /**
   * Sums `(Int, Int)` values by key as a `Long` and folds the group sums. Empty input returns
   * zero. A null component drops the row before a fused filter or map. Any other cell type fails.
   * The total does not wrap at `Int`.
   */
  def groupedSum(plan: Plan[(Int, Int)]): Long

  /**
   * Executes a plan and returns the first n results.
   */
  def take[A](plan: Plan[A], n: Int): Seq[A]

  /**
   * Returns the stable, readable description of what `plan` will run: the plan, the path the
   * planner chooses for it (columnar with its physical operator tree, or row fallback with the
   * refusal reason), without executing any action.
   */
  def explain(plan: Plan[?]): String

  /**
   * Executes a plan like [[execute]] and returns the rows together with the metrics of the run.
   * The run gets its own metrics sink, so concurrent measured actions never mix numbers.
   */
  def collectMeasured[A](plan: Plan[A]): Measured[Seq[A]]

  /**
   * Counts a plan like [[count]] and returns the count together with the metrics of the run.
   * `outputRows` is `None`: the action returns a scalar, not rows.
   */
  def countMeasured[A](plan: Plan[A]): Measured[Long]
}

/**
 * Global registry for the execution service. The execution module will register an implementation
 * here.
 */
private[scarlet] object ExecutionService {

  private val placeholder: ExecutionService = new ExecutionService {
    def execute[A](plan: Plan[A]): Seq[A] = {
      throw new UnsupportedOperationException(
        "No execution service registered. Please ensure the execution module is properly initialized.",
      )
    }

    def executePartitions[A](plan: Plan[A]): Seq[Partition[A]] = {
      throw new UnsupportedOperationException(
        "No execution service registered. Please ensure the execution module is properly initialized.",
      )
    }

    def count[A](plan: Plan[A]): Long = {
      throw new UnsupportedOperationException(
        "No execution service registered. Please ensure the execution module is properly initialized.",
      )
    }

    def sumInt(plan: Plan[Int]): Long = {
      throw new UnsupportedOperationException(
        "No execution service registered. Please ensure the execution module is properly initialized.",
      )
    }

    def sumLong(plan: Plan[Long]): Long = {
      throw new UnsupportedOperationException(
        "No execution service registered. Please ensure the execution module is properly initialized.",
      )
    }

    def sumWideLong(plan: Plan[Row], ordinal: Int): Long = {
      throw new UnsupportedOperationException(
        "No execution service registered. Please ensure the execution module is properly initialized.",
      )
    }

    def minWideInt(plan: Plan[Row], ordinal: Int): Int = {
      throw new UnsupportedOperationException(
        "No execution service registered. Please ensure the execution module is properly initialized.",
      )
    }

    def maxWideInt(plan: Plan[Row], ordinal: Int): Int = {
      throw new UnsupportedOperationException(
        "No execution service registered. Please ensure the execution module is properly initialized.",
      )
    }

    def minWideLong(plan: Plan[Row], ordinal: Int): Long = {
      throw new UnsupportedOperationException(
        "No execution service registered. Please ensure the execution module is properly initialized.",
      )
    }

    def maxWideLong(plan: Plan[Row], ordinal: Int): Long = {
      throw new UnsupportedOperationException(
        "No execution service registered. Please ensure the execution module is properly initialized.",
      )
    }

    def countWideDistinct(plan: Plan[Row], ordinal: Int): Long = {
      throw new UnsupportedOperationException(
        "No execution service registered. Please ensure the execution module is properly initialized.",
      )
    }

    def sumDouble(plan: Plan[Double]): Double = {
      throw new UnsupportedOperationException(
        "No execution service registered. Please ensure the execution module is properly initialized.",
      )
    }

    def sumFloat(plan: Plan[Float]): Float = {
      throw new UnsupportedOperationException(
        "No execution service registered. Please ensure the execution module is properly initialized.",
      )
    }

    def groupedSum(plan: Plan[(Int, Int)]): Long = {
      throw new UnsupportedOperationException(
        "No execution service registered. Please ensure the execution module is properly initialized.",
      )
    }

    def take[A](plan: Plan[A], n: Int): Seq[A] = {
      throw new UnsupportedOperationException(
        "No execution service registered. Please ensure the execution module is properly initialized.",
      )
    }

    def explain(plan: Plan[?]): String = {
      throw new UnsupportedOperationException(
        "No execution service registered. Please ensure the execution module is properly initialized.",
      )
    }

    def collectMeasured[A](plan: Plan[A]): Measured[Seq[A]] = {
      throw new UnsupportedOperationException(
        "No execution service registered. Please ensure the execution module is properly initialized.",
      )
    }

    def countMeasured[A](plan: Plan[A]): Measured[Long] = {
      throw new UnsupportedOperationException(
        "No execution service registered. Please ensure the execution module is properly initialized.",
      )
    }
  }

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  @volatile private var current: ExecutionService = placeholder

  /**
   * Serializes [[set]] and [[registerIfEmpty]]. [[get]] and [[unregistered]] stay lock-free and
   * read the volatile reference.
   */
  private val registration = new Object

  def get: ExecutionService =
    val count = asks.get()
    count.incrementAndGet()
    current

  private val asks: ThreadLocal[AtomicLong] = ThreadLocal.withInitial(() => new AtomicLong(0L))

  /**
   * How often this thread has asked for the service, which it does for every action. When the
   * number is the same after some work, that work ran no query.
   */
  private[scarlet] def asked: Long = asks.get().get()

  /** Replaces the installed service. Shares [[registration]] with [[registerIfEmpty]]. */
  def set(service: ExecutionService): Unit =
    registration.synchronized {
      current = service
    }

  /**
   * Installs `service` when [[get]] is still the placeholder. Returns whether this call installed
   * it. A concurrent [[set]] cannot land between the check and the write.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  private[scarlet] def registerIfEmpty(service: ExecutionService): Boolean =
    registration.synchronized {
      if (current eq placeholder) {
        current = service
        true
      } else {
        false
      }
    }

  /**
   * True while [[get]] is still the placeholder installed before any service is registered.
   * Identity, not structural equality: a different implementation is registered even when it also
   * rejects execution.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  private[scarlet] def unregistered: Boolean = current eq placeholder
}
