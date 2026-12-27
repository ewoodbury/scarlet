package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import scala.annotation.tailrec

import net.sf.jsqlparser.statement.Statement
import net.sf.jsqlparser.statement.select.Select
import net.sf.jsqlparser.util.deparser.{ExpressionDeParser, SelectDeParser, StatementDeParser}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ExecutionService, WideInput}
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

  private[sql] final class Cache(val rendering: String):
    private val rows = new java.util.LinkedHashMap[String, QueryResult]()

    def get(key: String): Option[QueryResult] = Option(rows.get(key))

    def put(key: String, value: QueryResult): Unit =
      val _ = rows.put(key, value)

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

  /** The statement rendered the way the parser prints it, for occurrence counting. */
  private[sql] def renderingOf(statement: Statement): String =
    val buffer = new java.lang.StringBuilder
    val expressions = new ExpressionDeParser()
    val selects = new SelectDeParser(expressions, buffer)
    expressions.setSelectVisitor(selects)
    expressions.setBuilder(buffer)
    val statements = new StatementDeParser(expressions, selects, buffer)
    val _ = statement.accept(statements)
    buffer.toString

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
        if volatileFragments.exists(fragment =>
            text.toLowerCase(Locale.ENGLISH).contains(fragment),
          )
        then convert
        else
          // Identical text can resolve to different relations when a CTE shadows a
          // base table (or another CTE). Key on the resolved bindings too, by the
          // identity of each dataset in scope, so only occurrences converted against
          // the same bindings share a result.
          val key = text + "|" + bindingOf(select, tables)
          active.get(key) match
            case Some(cached) => cached
            case None =>
              val result = convert
              result match
                case QueryResult.Rows(built) if active.occurrences(text) >= 2 =>
                  val materialized = QueryResult.Rows(materialize(built))
                  active.put(key, materialized)
                  materialized
                case value: QueryResult.Value if active.occurrences(text) >= 2 =>
                  // A scalar value is an immutable cell; a repeated identical scalar
                  // subquery folds to the same value, so reuse it instead of re-running.
                  active.put(key, value)
                  value
                case _ => result
      case _ => convert

  /** [[rows]] for a select that must produce rows; a scalar value is unsupported. */
  private[sql] def rowsOnly(
      select: Select,
      tables: Map[String, Dataset[Row]],
      node: AnyRef,
  )(convert: => QueryResult): Dataset[Row] =
    rows(select, tables, SqlConvert.explaining.value)(convert) match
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
   * Executes `rows` once and caches it as column arrays. When the plan lowers to the column
   * executor, the batches become `WideInput`s directly, with no `Cell` round trip; any other shape
   * falls back to collecting rows and rebuilding through `WideInput.ofCells`.
   */
  private[sql] def materialize(rows: Dataset[Row]): Dataset[Row] =
    ExecutionService.get
      .executeWideInputs(DatasetPlans.plan(rows))
      .map(inputs => DatasetPlans.ofColumns(inputs, 1))
      .getOrElse {
        val collected = rows.collect().toVector
        val fields = SqlConvert.fieldsOf(rows)
        val inputs = fields.zipWithIndex.map { (field, ordinal) =>
          WideInput.ofCells(
            field,
            collected.map(row => row.cells.lift(ordinal).getOrElse(Cell.Null)),
          )
        }
        DatasetPlans.ofColumns(inputs, 1)
      }
