package com.ewoodbury.scarlet.core

/**
 * A lazy table a host can scan without first materializing every row.
 *
 * `scan` may be called once per query. `projection` is the columns the plan reads, in schema
 * order, or `None` when every column is read. The cursor yields those columns in that same order.
 * `limit` is an optimization hint: a source may ignore it, and the engine still returns the
 * correct rows. The engine always closes the cursor, including when the query stops early, fails,
 * is cancelled, or times out.
 *
 * A scan runs on the query's task threads. Do not share one open cursor across threads.
 */
trait TableSource:

  /** Column names and kinds, in ordinal order. Names are unique and non-empty. */
  def schema: Vector[ColumnField]

  /** Row estimate the planner may use. `None` when the source does not know. */
  def estimatedRows: Option[Long] = None

  /**
   * Open one forward-only cursor over the projected columns.
   *
   * `projection` `None` asks for [[schema]] in order. A named projection lists schema names in
   * schema order, never empty and never with a duplicate. An unknown name is refused.
   */
  def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor
