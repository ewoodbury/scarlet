package com.ewoodbury.scarlet.execution

import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/** Columnar and row reads of one SQL string. The suite passes its own tables. */
trait SqlCells extends Matchers:
  this: SqlBatch =>

  protected def cells(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(result) =>
        val shape = ColumnarPlanner.lower(result.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")

  /** The columnar and plain reads of one statement over the given tables agree. */
  protected def run(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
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
  protected def tables: Map[String, DistCollection[WideRow]]

  /** [[SqlCells.run]] over the suite's tables. */
  protected def run(sql: String): List[Vector[Cell]] =
    run(sql, tables)
