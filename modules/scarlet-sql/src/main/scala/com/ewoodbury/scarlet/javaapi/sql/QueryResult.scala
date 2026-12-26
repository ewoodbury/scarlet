package com.ewoodbury.scarlet.javaapi.sql

import java.util.Spliterator
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.function.Consumer

import com.ewoodbury.scarlet.api.ScarletEngine
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.{ScarletFailure, WideFields}
import com.ewoodbury.scarlet.javaapi.internal.Records
import com.ewoodbury.scarlet.javaapi.{Batch, Cursor, Row}
import com.ewoodbury.scarlet.sql.QueryResult as ScalaResult

/**
 * One SQL result for Java hosts: rows for a row projection, one `Long` for a scalar aggregate.
 * [[rows]] and [[openCursor]] execute the row result — under the
 * [[com.ewoodbury.scarlet.javaapi.ScarletEngine]] that created it when an engine overload of
 * [[Sql]] was used, and with the options the run retained — and [[scalarValue]] reads the scalar a
 * computed aggregate produced.
 */
final class QueryResult private[javaapi] (
    result: ScalaResult,
    engine: Option[ScarletEngine],
):

  /** True when the statement computed a scalar aggregate; false when it projected rows. */
  def isScalar(): Boolean =
    result match
      case ScalaResult.Value(_, _) => true
      case ScalaResult.Rows(_) => false

  /**
   * The scalar this result computed. Throws `IllegalStateException` when the result projects rows
   * or when the scalar is SQL NULL (`sum`/`min`/`max` over an empty input).
   */
  def scalarValue(): Long =
    result match
      case ScalaResult.Value(Some(value), _) => value
      case ScalaResult.Value(None, _) =>
        throw new IllegalStateException("this scalar is NULL; scalarValue needs a value")
      case ScalaResult.Rows(_) =>
        throw new IllegalStateException("this result projects rows; scalarValue needs a scalar")

  /**
   * Executes the row result and returns its rows in the engine's deterministic row order. Throws
   * `IllegalStateException` when the result is a scalar or when its bound engine has closed.
   */
  def rows(): Array[Row] =
    result match
      case ScalaResult.Rows(rows) =>
        val collected = engine.fold(rows.collect())(bound => bound.collect(rows))
        collected.toArray.map(row => Row.fromCore(row))
      case ScalaResult.Value(_, _) =>
        throw new IllegalStateException("this result is a scalar; rows() needs a row result")

  /**
   * Executes the row result and opens a closeable [[com.ewoodbury.scarlet.javaapi.Cursor]] over
   * its columnar batches. Throws `IllegalStateException` when the result is a scalar or when its
   * bound engine has closed.
   */
  def openCursor(): Cursor =
    result match
      case ScalaResult.Rows(rows) =>
        val cursor = engine.fold(rows.openColumns())(bound => bound.openColumns(rows))
        new Cursor(cursor)
      case ScalaResult.Value(_, _) =>
        throw new IllegalStateException(
          "this result is a scalar; openCursor() needs a row result",
        )

  /**
   * Executes the row result and returns a sequential stream of its rows. Closing the stream closes
   * the underlying cursor, including when the caller stops early. Throws `IllegalStateException`
   * when the result is a scalar or when its bound engine has closed.
   */
  def stream(): java.util.stream.Stream[Row] =
    result match
      case ScalaResult.Rows(_) =>
        val cursor = openCursor()
        java.util.stream.StreamSupport
          .stream(new RowSpliterator(cursor), false)
          .onClose(() => cursor.close())
      case ScalaResult.Value(_, _) =>
        throw new IllegalStateException("this result is a scalar; stream() needs a row result")

  /**
   * Executes the row result and builds one record of `recordClass` per row. Columns match record
   * component names, in any order. A missing name, a wrong kind, or a null in a primitive
   * component throws and names the field. A scalar result is refused.
   */
  def as[R](recordClass: Class[R]): java.util.List[R] =
    result match
      case ScalaResult.Value(_, _) =>
        throw ScarletFailure.user("this result is a scalar; as needs a row result")
      case ScalaResult.Rows(rows) =>
        val fields = WideFields
          .known(rows.plan)
          .getOrElse(throw ScarletFailure.user("the result schema is not known"))
        val collected = engine.fold(rows.collect())(bound => bound.collect(rows))
        Records.read(recordClass, fields, collected)

private final class RowSpliterator(cursor: Cursor) extends Spliterator[Row]:

  private val batch = new AtomicReference[Batch]
  private val index = new AtomicInteger

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  override def tryAdvance(action: Consumer[? >: Row]): Boolean =
    val found = current()
    if found == null then false
    else
      action.accept(found.row(index.getAndIncrement()))
      true

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  override def trySplit(): Spliterator[Row] = null

  override def estimateSize(): Long = Long.MaxValue

  override def characteristics(): Int = Spliterator.ORDERED

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def current(): Batch =
    val found = batch.get()
    if found != null && index.get() < found.rowCount() then found
    else if !cursor.hasNext() then null
    else
      val next = cursor.next()
      batch.set(next)
      index.set(0)
      if next.rowCount() == 0 then current() else next
