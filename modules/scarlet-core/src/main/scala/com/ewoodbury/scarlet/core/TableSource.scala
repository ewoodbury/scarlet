package com.ewoodbury.scarlet.core

/** The comparison a [[TablePredicate.Compare]] applies to one column. */
enum TableCompareOp:
  case Gt, Ge, Lt, Le, Eq, Ne, Like, Unlike

/**
 * A predicate the engine may push to a [[TableSource]] as a hint.
 *
 * A source may use it to skip rows or row groups that cannot match, but it must never drop a row
 * that matches. The engine still evaluates the original filter, so ignoring the hint is always
 * correct. The values are public [[Cell]]s of the column's kind; a null value never matches an
 * ordered compare.
 */
enum TablePredicate:
  case Compare(column: String, op: TableCompareOp, value: Cell)
  case IsNull(column: String)
  case IsNotNull(column: String)
  case And(left: TablePredicate, right: TablePredicate)
  case Or(left: TablePredicate, right: TablePredicate)
  case Not(input: TablePredicate)

/**
 * A lazy table a host can scan without first materializing every row.
 *
 * `scan` may be called once per query. `projection` is the columns the plan reads, in schema
 * order, or `None` when every column is read. The cursor yields those columns in that same order.
 * `limit` is an optimization hint: a source may ignore it, and the engine still returns the
 * correct rows. The optional `predicate` is also a hint: a source may skip rows that cannot match
 * it, and the engine still evaluates the full filter, so a source that ignores the hint is always
 * correct. The engine always closes the cursor, including when the query stops early, fails, is
 * cancelled, or times out.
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

  /**
   * Open one forward-only cursor over the projected columns with an optional predicate hint.
   *
   * The default ignores the hint and delegates to the two-argument [[scan]], so existing sources
   * need no change. A source that overrides this may skip rows the predicate proves cannot match,
   * but must keep every matching row; the engine still applies the full residual filter.
   */
  def scan(
      projection: Option[Seq[String]],
      limit: Option[Long],
      predicate: Option[TablePredicate],
  ): ColumnarCursor =
    val _ = predicate
    scan(projection, limit)

  /**
   * Open one forward-only cursor over the projected columns with an optional predicate hint and an
   * optional runtime join bloom. The default ignores the bloom and delegates to the three-argument
   * [[scan]], so existing sources need no change. A source that overrides this may drop rows whose
   * key is definitely absent from the bloom before decoding payload columns, but must keep every
   * row the bloom cannot rule out (including null keys); the engine still applies the full
   * residual filter.
   */
  def scan(
      projection: Option[Seq[String]],
      limit: Option[Long],
      predicate: Option[TablePredicate],
      bloom: Option[com.ewoodbury.scarlet.core.internal.ScanBloom],
      bloomColumn: Option[String],
  ): ColumnarCursor =
    val _ = (bloom, bloomColumn)
    scan(projection, limit, predicate)
