package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import scala.annotation.tailrec
import scala.reflect.ClassTag

import net.sf.jsqlparser.statement.select.Select

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{
  DecimalRules,
  ExecutionService,
  ScarletFailure,
  WideInput,
}
import com.ewoodbury.scarlet.sql.QueryResult

/**
 * Structurally identical non-correlated subqueries in one statement run once. The first occurrence
 * converts and, when the statement rendering shows the subquery text at least twice, materializes
 * its rows (or caches a scalar value); later identical occurrences read the cached result. The key
 * also carries the resolved table bindings in scope, so identical text under a shadowing CTE does
 * not share. Derived tables do not see the outer row, and a CTE body shared with a derived table
 * converts through the same path. The cache lives only inside one `dispatch` call, so a later
 * execution sees current data, and `EXPLAIN` installs no cache and executes nothing.
 * Volatile-looking text skips sharing.
 */
private[sql] object SqlShared:

  /**
   * Most statements never ask for their text, and printing it takes longer than a count that the
   * footer of a file answers. So `text` runs when the first one asks.
   */
  private[sql] final class Cache(text: => SqlMentions):
    lazy val mentions: SqlMentions = text
    private def rendering: String = mentions.rendering
    private val rows = new java.util.LinkedHashMap[String, QueryResult]()
    private val retained = new java.util.concurrent.atomic.AtomicLong(0L)

    def get(key: String): Option[QueryResult] = Option(rows.get(key))

    /** Stores `value`, adding its retained-size estimate to the cache's running total. */
    def put(key: String, value: QueryResult, estimate: Long = 0L): Unit =
      val _ = rows.put(key, value)
      val _ = retained.addAndGet(estimate)

    /** Retained-size estimates of the row results this cache holds. */
    def retainedBytes: Long = retained.get()

    /** Non-overlapping occurrences of the subquery's rendering in the statement. */
    def occurrences(key: String): Int =
      @tailrec def count(from: Int, found: Int): Int =
        if from > rendering.length - key.length then found
        else
          val at = rendering.indexOf(key, from)
          if at < 0 then found else count(at + key.length, found + 1)
      count(0, 0)

  private[sql] val cache: scala.util.DynamicVariable[Option[Cache]] =
    scala.util.DynamicVariable(None)

  private val volatileFragments: Vector[String] = Vector(
    "rand(",
    "random(",
    "uuid(",
    "now(",
    "current_timestamp",
    "current_date",
    "current_time",
    "localtime",
    "localtimestamp",
    "nextval(",
    "currval(",
  )

  def rows(
      select: Select,
      tables: Map[String, Dataset[Row]],
      explainOnly: Boolean,
  )(convert: => QueryResult): QueryResult =
    cache.value match
      case Some(active) if !explainOnly =>
        val text = select.toString
        if volatile(text) then convert
        else
          // Identical text can resolve to different relations when a CTE shadows a
          // base table (or another CTE). Key on the resolved bindings too, by the
          // identity of each dataset in scope, so only occurrences converted against
          // the same bindings share a result.
          val key = keyOf(select, tables)
          active.get(key) match
            case Some(cached) => cached
            case None =>
              val result = convert
              result match
                case QueryResult.Rows(built) if active.occurrences(text) >= 2 =>
                  val (materialized, estimate) = materializeCounted(built)
                  // A retained result counts against the query's memory limit like any
                  // other working set. When it (plus what the cache already holds) would
                  // pass the limit, skip the cache and let the next occurrence convert
                  // again: results stay the same, only the reuse is lost.
                  QueryOptions.current.memoryLimitBytes match
                    case Some(limit) if active.retainedBytes + estimate > limit =>
                      QueryResult.Rows(materialized)
                    case _ =>
                      active.put(key, QueryResult.Rows(materialized), estimate)
                      QueryResult.Rows(materialized)
                case value: QueryResult.Value if active.occurrences(text) >= 2 =>
                  // A scalar value is an immutable cell; a repeated identical scalar
                  // subquery folds to the same value, so reuse it instead of re-running.
                  active.put(key, value)
                  value
                case _ => result
      case _ => convert

  /** Whether `text` names something that may differ each time it is asked for. */
  private[sql] def volatile(text: String): Boolean =
    volatileFragments.exists(fragment => text.toLowerCase(Locale.ENGLISH).contains(fragment))

  private def keyOf(select: Select, tables: Map[String, Dataset[Row]]): String =
    select.toString + "|" + bindingOf(select, tables)

  /**
   * Whether [[answer]] may give the result of `select`: it is to be run, always gives the same,
   * and has no result yet. With a memory limit it may not, because the groups would be held.
   */
  private[sql] def shares(select: Select, tables: Map[String, Dataset[Row]]): Boolean =
    !SqlConvert.explaining.value && !volatile(select.toString) &&
      QueryOptions.current.memoryLimitBytes.isEmpty &&
      cache.value.exists(_.get(keyOf(select, tables)).isEmpty)

  /** Leaves the result of `select` for [[rows]] to find. */
  private[sql] def answer(
      select: Select,
      tables: Map[String, Dataset[Row]],
      result: QueryResult,
  ): Unit = cache.value.foreach(_.put(keyOf(select, tables), result))

  /** Runs `rows` once and keeps every column of the result. */
  private[sql] def kept(rows: Dataset[Row]): Dataset[Row] =
    DatasetPlans.ofColumns(columnsOf(rows), 1)

  /** [[rows]] for a select that must produce rows; a scalar value is unsupported. */
  private[sql] def rowsOnly(
      select: Select,
      tables: Map[String, Dataset[Row]],
      node: AnyRef,
  )(convert: => QueryResult): Dataset[Row] =
    rows(select, tables, SqlConvert.explaining.value)(convert) match
      case QueryResult.Rows(built) => built
      case QueryResult.Value(_, _) =>
        // The same text was read as a scalar before, so its kept answer is not a table.
        convert match
          case QueryResult.Rows(built) => built
          case QueryResult.Value(_, _) => SqlConvert.unsupported(node)

  /**
   * The resolved bindings the select can reference, by dataset identity, sorted by name. Bindings
   * whose name never appears in the select text cannot change its result, so excluding them keeps
   * a CTE body and an identical derived table shareable.
   */
  private def bindingOf(select: Select, tables: Map[String, Dataset[Row]]): String =
    val text = select.toString
    tables
      .filter { case (name, _) => referenced(text, name) }
      .toVector
      .sortBy { case (name, _) => name.toLowerCase(Locale.ENGLISH) }
      .map { case (name, rows) =>
        s"${name.toLowerCase(Locale.ENGLISH)}=${System.identityHashCode(rows)}"
      }
      .mkString(",")

  private def referenced(text: String, name: String): Boolean =
    java.util.regex.Pattern
      .compile(
        "(?i)(?<![A-Za-z0-9_])" + java.util.regex.Pattern.quote(name) + "(?![A-Za-z0-9_])",
      )
      .matcher(text)
      .find()

  /**
   * Executes `rows` once and caches it as column arrays. A table column the statement never names
   * is not read. It stays in its place as nulls, so every ordinal keeps its meaning.
   */
  private[sql] def materialize(rows: Dataset[Row]): Dataset[Row] =
    materializeCounted(rows)._1

  /**
   * [[materialize]] plus an estimate of the retained result's size, for the cache's memory bound:
   * rows times `8 * fields + 16`, the same per-row price `TableScanRun` uses for a retained batch.
   */
  /** Every column of `rows`, without dropping the ones the statement does not mention. */
  private[sql] def materializedColumns(rows: Dataset[Row]): Vector[WideInput] = columnsOf(rows)

  private def materializeCounted(rows: Dataset[Row]): (Dataset[Row], Long) =
    val fields = SqlConvert.fieldsOf(rows)
    if fields.map(_.name).distinct.size != fields.size then
      val repeated = fields
        .map(_.name)
        .groupBy(identity)
        .collect { case (name, all) if all.size > 1 => name }
      throw ScarletFailure.user(s"column names must be unique: ${repeated.mkString(", ")}")
    val unread = cache.value.fold(Set.empty[Int])(_.mentions.unread(rows))
    val columns =
      if unread.isEmpty then columnsOf(rows)
      else
        val unnamed = fields.indices.filterNot(unread.contains).toVector
        // Something has to carry the row count.
        val kept = if unnamed.isEmpty then Vector(0) else unnamed
        val read = columnsOf(rows.projectColumns(kept.flatMap { ordinal =>
          fields.lift(ordinal).map(field => (ordinal, field.name))
        }))
        val length = read.headOption.map(_.length).getOrElse(0)
        fields.zipWithIndex.map { (field, ordinal) =>
          read.lift(kept.indexOf(ordinal)).getOrElse(WideInput.allNull(field, length))
        }
    val estimate =
      columns.headOption.map(_.length.toLong * (8L * columns.size + 16L)).getOrElse(0L)
    (DatasetPlans.ofColumns(columns, 1), estimate)

  /**
   * Runs `rows` once as column arrays. The wide path keeps the arrays directly; the fallback reads
   * the collected rows into typed primitive arrays so no per-column `Vector` of boxed `Cell`s is
   * built during the rebuild.
   */
  private def columnsOf(written: Dataset[Row]): Vector[WideInput] =
    // The statement is simplified when all of it is converted, and these rows are read before.
    val rows = SqlBind.prepare(written)
    ExecutionService.get
      .executeWideInputs(DatasetPlans.plan(rows))
      .getOrElse {
        val collected = rows.collect()
        val fields = SqlConvert.fieldsOf(rows)
        val columns = fields.map(field => ColumnAcc.of(field, collected.size)).toArray
        @tailrec
        def fillRows(iterator: Iterator[Row], row: Int): Unit =
          if iterator.hasNext then
            val current = iterator.next()
            @tailrec
            def fill(ordinal: Int): Unit =
              if ordinal < columns.length then
                columns(ordinal).add(current.cells.lift(ordinal).getOrElse(Cell.Null), row)
                fill(ordinal + 1)
            fill(0)
            fillRows(iterator, row + 1)
        fillRows(collected.iterator, 0)
        columns.zip(fields).map((column, field) => column.build(field)).toVector
      }

  /** One fallback column under construction: primitive values plus a presence flag per row. */
  private sealed trait ColumnAcc:
    def add(cell: Cell, row: Int): Unit
    def build(field: ColumnField): WideInput

  private final class PrimitiveAcc[A](
      field: ColumnField,
      length: Int,
      empty: A,
      read: Cell => Option[A],
      buildWith: (Array[A], Array[Boolean]) => WideInput,
  )(using ClassTag[A])
      extends ColumnAcc:
    private val values: Array[A] = new Array[A](length)
    private val present: Array[Boolean] = new Array[Boolean](length)
    def add(cell: Cell, row: Int): Unit =
      read(cell) match
        case Some(value) =>
          present(row) = true
          values(row) = value
        case None =>
          cell match
            case Cell.Null =>
              present(row) = false
              values(row) = empty
            case other =>
              throw new IllegalArgumentException(
                s"${field.name} is $other, expected ${field.kind}",
              )
    def build(field: ColumnField): WideInput = buildWith(values, present)

  private final class UuidAcc(field: ColumnField, length: Int) extends ColumnAcc:
    private val msbs: Array[Long] = new Array[Long](length)
    private val lssbs: Array[Long] = new Array[Long](length)
    private val present: Array[Boolean] = new Array[Boolean](length)
    def add(cell: Cell, row: Int): Unit =
      cell match
        case Cell.Uuid(msb, lsb) =>
          present(row) = true
          msbs(row) = msb
          lssbs(row) = lsb
        case Cell.Null =>
          present(row) = false
          msbs(row) = 0L
          lssbs(row) = 0L
        case other =>
          throw new IllegalArgumentException(s"${field.name} is $other, expected ${field.kind}")
    def build(field: ColumnField): WideInput =
      WideInput.nullableUuids(field.name, msbs, lssbs, present)

  /** A decimal of more than 18 digits, as a sum is. */
  private final class DecimalAcc(length: Int) extends ColumnAcc:
    private val cells: Array[Cell] = Array.fill(length)(Cell.Null)
    def add(cell: Cell, row: Int): Unit = cells(row) = cell
    def build(field: ColumnField): WideInput = WideInput.ofCells(field, cells.toVector)

  private object ColumnAcc:
    def of(field: ColumnField, length: Int): ColumnAcc =
      field.kind match
        case ColumnKind.Uuid => new UuidAcc(field, length)
        case ColumnKind.Decimal(precision, _) if precision > DecimalRules.MaxPrecision =>
          new DecimalAcc(length)
        case _ => primitive(field, length)

    private def primitive(field: ColumnField, length: Int): ColumnAcc =
      field.kind match
        case ColumnKind.Int32 =>
          new PrimitiveAcc(
            field,
            length,
            0,
            cell =>
              cell match
                case Cell.Int32(value) => Some(value);
                case _ => None,
            (values, present) => WideInput.nullableInts(field.name, values, present),
          )
        case ColumnKind.Int64 =>
          new PrimitiveAcc(
            field,
            length,
            0L,
            cell =>
              cell match
                case Cell.Int64(value) => Some(value);
                case _ => None,
            (values, present) => WideInput.nullableLongs(field.name, values, present),
          )
        case ColumnKind.Float64 =>
          new PrimitiveAcc(
            field,
            length,
            0.0,
            cell =>
              cell match
                case Cell.Float64(value) => Some(value);
                case _ => None,
            (values, present) => WideInput.nullableDoubles(field.name, values, present),
          )
        case ColumnKind.Float32 =>
          new PrimitiveAcc(
            field,
            length,
            0.0f,
            cell =>
              cell match
                case Cell.Float32(value) => Some(value);
                case _ => None,
            (values, present) => WideInput.nullableFloats(field.name, values, present),
          )
        case ColumnKind.Bool =>
          new PrimitiveAcc(
            field,
            length,
            false,
            cell =>
              cell match
                case Cell.Bool(value) => Some(value);
                case _ => None,
            (values, present) => WideInput.nullableBools(field.name, values, present),
          )
        case ColumnKind.Utf8 =>
          new PrimitiveAcc(
            field,
            length,
            "",
            cell =>
              cell match
                case Cell.Utf8(value) => Some(value);
                case _ => None,
            (values, present) => WideInput.nullableStrings(field.name, values, present),
          )
        case ColumnKind.Decimal(precision, scale) =>
          new PrimitiveAcc(
            field,
            length,
            0L,
            cell =>
              cell match
                case Cell.Decimal(_, _, value) => Some(value);
                case _ => None,
            (values, present) =>
              WideInput.nullableDecimals(field.name, precision, scale, values, present),
          )
        case ColumnKind.Date =>
          new PrimitiveAcc(
            field,
            length,
            0,
            cell =>
              cell match
                case Cell.Date(value) => Some(value);
                case _ => None,
            (values, present) => WideInput.nullableDates(field.name, values, present),
          )
        case ColumnKind.Timestamp =>
          new PrimitiveAcc(
            field,
            length,
            0L,
            cell =>
              cell match
                case Cell.Timestamp(value) => Some(value);
                case _ => None,
            (values, present) => WideInput.nullableTimestamps(field.name, values, present),
          )
        case ColumnKind.Time =>
          new PrimitiveAcc(
            field,
            length,
            0L,
            cell =>
              cell match
                case Cell.Time(value) => Some(value);
                case _ => None,
            (values, present) => WideInput.nullableTimes(field.name, values, present),
          )
        case ColumnKind.Binary =>
          new PrimitiveAcc(
            field,
            length,
            BinaryBytes.empty,
            cell =>
              cell match
                case Cell.Binary(value) => Some(value);
                case _ => None,
            (values, present) => WideInput.nullableBinaries(field.name, values, present),
          )
        case other =>
          throw new IllegalArgumentException(s"${field.name} kind $other is not supported")
