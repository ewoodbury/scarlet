package com.ewoodbury.scarlet.execution

import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Columnar and row reads of one SQL string. The suite passes its own tables. */
trait SqlCells extends Matchers:
  this: SqlBatch =>

  protected def cells(
      sql: String,
      tables: Map[String, Dataset[Row]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case QueryResult.Rows(result) =>
        val shape = PhysicalPlanner.lower(result.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        result.collect().toList.map(_.cells)
      case QueryResult.Value(Some(_), _) => fail(s"expected rows: $sql")

      case QueryResult.Value(None, _) => fail("expected a scalar value")

  /** The columnar and plain reads of one statement over the given tables agree. */
  protected def run(
      sql: String,
      tables: Map[String, Dataset[Row]],
  ): List[Vector[Cell]] =
    val columnar = cells(sql, tables, columnar = true)
    val plain = cells(sql, tables, columnar = false)
    columnar shouldBe plain
    columnar

/**
 * SQL cells suites with one pinned fixture: the one-argument `run` over the suite's own tables.
 * Suites keep their fixtures, expected rows, and query strings; only the wrapper moves.
 */
trait SqlFixtureCells extends SqlCells:
  this: SqlBatch =>

  /** The suite's pinned input fixture. */
  protected def tables: Map[String, Dataset[Row]]

  /** [[SqlCells.run]] over the suite's tables. */
  protected def run(sql: String): List[Vector[Cell]] =
    run(sql, tables)
