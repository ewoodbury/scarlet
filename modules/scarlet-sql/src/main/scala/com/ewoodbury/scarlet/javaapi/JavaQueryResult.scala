package com.ewoodbury.scarlet.javaapi

import com.ewoodbury.scarlet.sql.SqlResult

/**
 * One SQL result for Java hosts: rows for a row projection, one `Long` for a scalar aggregate.
 * [[rows]] and [[openCursor]] execute the row result — with the options the run retained, when the
 * run took them — and [[scalarValue]] reads the scalar a computed aggregate produced.
 */
final class JavaQueryResult private[javaapi] (result: SqlResult):

  /** True when the statement computed a scalar aggregate; false when it projected rows. */
  def isScalar(): Boolean =
    result match
      case SqlResult.Value(_, _) => true
      case SqlResult.Rows(_) => false

  /**
   * The scalar this result computed. Throws `IllegalStateException` when the result projects rows.
   */
  def scalarValue(): Long =
    result match
      case SqlResult.Value(value, _) => value
      case SqlResult.Rows(_) =>
        throw new IllegalStateException("this result projects rows; scalarValue needs a scalar")

  /**
   * Executes the row result and returns its rows in the engine's deterministic row order. Throws
   * `IllegalStateException` when the result is a scalar.
   */
  def rows(): Array[JavaRow] =
    result match
      case SqlResult.Rows(rows) => rows.collect().toArray.map(row => new JavaRow(row))
      case SqlResult.Value(_, _) =>
        throw new IllegalStateException("this result is a scalar; rows() needs a row result")

  /**
   * Executes the row result and opens a closeable [[JavaCursor]] over its columnar batches. Throws
   * `IllegalStateException` when the result is a scalar.
   */
  def openCursor(): JavaCursor =
    result match
      case SqlResult.Rows(rows) => new JavaCursor(rows.openColumns())
      case SqlResult.Value(_, _) =>
        throw new IllegalStateException("this result is a scalar; openCursor() needs a row result")
