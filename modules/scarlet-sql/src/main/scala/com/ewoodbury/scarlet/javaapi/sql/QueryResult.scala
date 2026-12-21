package com.ewoodbury.scarlet.javaapi.sql

import com.ewoodbury.scarlet.api.ScarletEngine
import com.ewoodbury.scarlet.javaapi.{Cursor, Row}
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
   * The scalar this result computed. Throws `IllegalStateException` when the result projects rows.
   */
  def scalarValue(): Long =
    result match
      case ScalaResult.Value(value, _) => value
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
        collected.toArray.map(row => new Row(row))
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
