package com.ewoodbury.scarlet.javaapi

/**
 * A lazy table a Java host can scan without first materializing every row.
 *
 * Subclass it, name the columns with [[columns]], and return boxed rows from [[read]]. Register
 * the subclass with [[Table.from]]. A scan runs when an action runs. `projection` is null when
 * every column is read, and otherwise the names in the order to return. `limit` is null when there
 * is no hint; a source may ignore it. The adapter still stops after that many rows, and it pulls
 * the next batch only when the engine asks. Each row is one `Object[]` of cells in that column
 * order, and a null cell is Java null. The engine closes the scan. An `AutoCloseable` iterator is
 * closed with the cursor, including when the scan stops early or fails.
 */
abstract class TableSource:

  /** Column names and kinds, in ordinal order. */
  def columns(): Columns

  /** Row estimate the planner may use. Null when the source does not know. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def estimatedRows(): java.lang.Long = null

  /**
   * The rows of one scan. `projection` null asks for [[columns]] in order. `limit` null asks for
   * every row.
   */
  def read(projection: Array[String], limit: java.lang.Long): java.util.Iterator[Array[Object]]
