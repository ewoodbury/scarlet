package com.ewoodbury.scarlet.javaapi.sql

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.WideRow
import com.ewoodbury.scarlet.javaapi.{JavaEngine, JavaQueryOptions, JavaTable}
import com.ewoodbury.scarlet.sql.Sql

/**
 * The SQL entry for Java hosts: one SELECT over named tables, with Java types at the boundary.
 * Tables are [[com.ewoodbury.scarlet.javaapi.JavaTable]] values keyed by the name the statement
 * references; the result is a [[JavaQueryResult]] — rows for a row projection, a `Long` for a
 * scalar aggregate. Per-query bounds come from [[com.ewoodbury.scarlet.javaapi.JavaQueryOptions]];
 * an engine overload runs the statement and any row actions on the returned [[JavaQueryResult]]
 * under the engine's conf and runtime without touching the process globals.
 *
 * A statement outside the closed set throws, and the message names the node. See
 * `docs/SQL-REFERENCE.md` for the supported grammar.
 */
object JavaSql:

  /** Runs `sql` over `tables` through the process facade and returns the result. */
  def run(sql: String, tables: java.util.Map[String, JavaTable]): JavaQueryResult =
    new JavaQueryResult(Sql.run(sql, toScala(tables)), None)

  /** Like [[run]], with per-query `options` applied to the bind and the returned rows' actions. */
  def run(
      sql: String,
      tables: java.util.Map[String, JavaTable],
      options: JavaQueryOptions,
  ): JavaQueryResult =
    new JavaQueryResult(Sql.run(sql, toScala(tables), options.options), None)

  /**
   * Runs `sql` over `tables` under `engine`'s conf and runtime; row actions on the returned
   * [[JavaQueryResult]] also run under `engine`.
   */
  def run(
      engine: JavaEngine,
      sql: String,
      tables: java.util.Map[String, JavaTable],
  ): JavaQueryResult =
    new JavaQueryResult(Sql.run(engine.engine, sql, toScala(tables)), Some(engine.engine))

  /** Like [[run(engine, sql, tables)]], with per-query `options` applied like [[run]]. */
  def run(
      engine: JavaEngine,
      sql: String,
      tables: java.util.Map[String, JavaTable],
      options: JavaQueryOptions,
  ): JavaQueryResult =
    new JavaQueryResult(
      Sql.run(engine.engine, sql, toScala(tables), options.options),
      Some(engine.engine),
    )

  /** Returns the stable description of what `sql` will run. Executes nothing. */
  def explain(sql: String, tables: java.util.Map[String, JavaTable]): String =
    Sql.explain(sql, toScala(tables))

  /** Like [[explain]], planned under `engine`'s conf. Executes nothing. */
  def explain(engine: JavaEngine, sql: String, tables: java.util.Map[String, JavaTable]): String =
    Sql.explain(engine.engine, sql, toScala(tables))

  private def toScala(
      tables: java.util.Map[String, JavaTable],
  ): Map[String, DistCollection[WideRow]] =
    def convert(
        iterator: java.util.Iterator[java.util.Map.Entry[String, JavaTable]],
        acc: Map[String, DistCollection[WideRow]],
    ): Map[String, DistCollection[WideRow]] =
      if !iterator.hasNext then acc
      else
        val entry = iterator.next()
        convert(iterator, acc + (entry.getKey -> entry.getValue.collection))
    convert(tables.entrySet().iterator(), Map.empty)
