package com.ewoodbury.scarlet.sql.internal

import java.lang.ref.WeakReference
import java.util.concurrent.atomic.AtomicReference

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.sql.{QueryResult, SqlParam}

/**
 * The last few plans of one prepared statement.
 *
 * What is kept is the relation, with a number in place of each table it reads, so no table, file,
 * or row is held. Nothing read from a table may be in it: a file can change between two runs. A
 * statement that ran a query while it was converted, such as a scalar aggregate or a shared
 * subquery, has such a result in its plan, and is converted again each time. So is one whose plan
 * reads anything but the tables it was given.
 *
 * A plan is used again for the same parameters and engine settings, and for tables that convert
 * the same way: lazy tables of the same schema and the same row estimate, or else the very same
 * collection. Threads may share it. Two that miss at once both convert.
 */
private[sql] final class SqlPlans:
  import SqlPlans.*

  private val kept = new AtomicReference(Vector.empty[Entry])

  /** The rows of the statement over `tables`: from a kept plan, or by `convert`, once. */
  def rows(tables: Map[String, Dataset[Row]], params: Vector[SqlParam], fixed: => Boolean)(
      convert: => QueryResult,
  ): QueryResult =
    if !params.forall(small) then convert
    else
      val named = tables.toVector.sortBy(_._1)
      val config = EngineConfig.get
      val limited = QueryOptions.current.memoryLimitBytes.isDefined
      kept.get().find(_.fits(named, params, config, limited)) match
        case Some(entry) => QueryResult.Rows(DatasetPlans(entry.over(named)))
        case None =>
          // Before the conversion, so that tables that change meanwhile do not match later.
          val inputs = named.map((name, rows) => Input.of(name, rows, named))
          val before = ExecutionService.asked
          val result = convert
          result match
            case QueryResult.Rows(rows)
                if ExecutionService.asked == before && EngineConfig.get == config && fixed =>
              entryOf(rows.plan, named, inputs, params, config, limited).foreach(keep)
            case _ => ()
          result

  private def keep(entry: Entry): Unit =
    val _ = kept.updateAndGet(others => (entry +: others.filterNot(_.same(entry))).take(Most))

  /** How many plans are kept now. */
  private[scarlet] def size: Int = kept.get().size

private[sql] object SqlPlans:

  /** Plans kept for one statement, which may run with a few sets of parameters in turn. */
  private val Most = 8

  /** A longer text or binary parameter would be held by its plan. */
  private val LongestParameter = 1024

  private def small(param: SqlParam): Boolean = param match
    case SqlParam.Text(value) => Option(value).forall(_.length <= LongestParameter)
    case SqlParam.Bytes(value) => value.length <= LongestParameter
    case _ => true

  /** What of a table the conversion of a statement depends on. */
  private enum Input:
    /**
     * A lazy table, by all that conversion asks its source. `first` is the first table over that
     * same collection: a statement that reads one table under two names may share its work.
     */
    case Lazy(name: String, schema: Vector[ColumnField], rows: Option[Long], first: Int)

    /** Any other collection, which is not kept from being freed. */
    case Same(name: String, rows: WeakReference[Dataset[Row]])

    def fits(other: String, found: Dataset[Row], named: Vector[(String, Dataset[Row])]): Boolean =
      this match
        case Same(name, rows) => name == other && rows.refersTo(found)
        case Lazy(name, schema, rows, first) =>
          name == other && (found.plan match
            case Plan.TableScan(source) =>
              source.schema == schema && source.estimatedRows == rows &&
              firstOf(found, named) == first
            case _ => false)

    /** False only for two that no table fits both of, or that may differ. */
    def same(other: Input): Boolean = (this, other) match
      case (Same(name, rows), Same(otherName, otherRows)) =>
        name == otherName && Option(rows.get()).exists(found => otherRows.refersTo(found))
      case (one: Lazy, two: Lazy) => one == two
      case _ => false

  private object Input:
    def of(name: String, rows: Dataset[Row], named: Vector[(String, Dataset[Row])]): Input =
      rows.plan match
        case Plan.TableScan(source) =>
          Input.Lazy(name, source.schema, source.estimatedRows, firstOf(rows, named))
        case _ => Input.Same(name, new WeakReference(rows))

  private def firstOf(rows: Dataset[Row], named: Vector[(String, Dataset[Row])]): Int =
    named.indexWhere(_._2 eq rows)

  /** The plans a relation over `tables` reads, table by table. */
  private def leaves(named: Vector[(String, Dataset[Row])]): Vector[Plan[?]] =
    named.flatMap((_, rows) => WideRel.of(rows.plan)._2)

  private final class Entry(
      private val rel: Rel,
      private val reads: Vector[Int],
      private val inputs: Vector[Input],
      private val params: Vector[SqlParam],
      private val config: EngineConfig,
      private val limited: Boolean,
  ):
    def fits(
        named: Vector[(String, Dataset[Row])],
        values: Vector[SqlParam],
        current: EngineConfig,
        limit: Boolean,
    ): Boolean =
      limit == limited && sameParams(params, values) && current == config &&
        inputs.corresponds(named)((input, table) => input.fits(table._1, table._2, named))

    def same(other: Entry): Boolean =
      limited == other.limited && sameParams(params, other.params) && config == other.config &&
        inputs.corresponds(other.inputs)((one, two) => one.same(two))

    /** The plan over other tables that [[fits]] took. Each run has a plan of its own. */
    def over(named: Vector[(String, Dataset[Row])]): Plan[Row] =
      val from = leaves(named)
      Plan.RelOp(rel, reads.map(from))

  /** None when the plan reads something that is not one of the tables. */
  private def entryOf(
      plan: Plan[Row],
      named: Vector[(String, Dataset[Row])],
      inputs: Vector[Input],
      params: Vector[SqlParam],
      config: EngineConfig,
      limited: Boolean,
  ): Option[Entry] = plan match
    case Plan.RelOp(rel, sources) =>
      val from = leaves(named)
      val reads = sources.map(source => from.indexWhere(_ eq source))
      Option.when(!reads.contains(-1))(new Entry(rel, reads, inputs, params, config, limited))
    case _ => None

  /** Equal, with `-0.0` apart from `0.0`. */
  def sameParams(left: Vector[SqlParam], right: Vector[SqlParam]): Boolean =
    left.corresponds(right) {
      case (SqlParam.Fractional(one), SqlParam.Fractional(two)) =>
        java.lang.Double.doubleToLongBits(one) == java.lang.Double.doubleToLongBits(two)
      case (one, two) => one == two
    }
