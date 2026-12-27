package com.ewoodbury.scarlet.execution

import org.scalatest.Suite

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * TPC-H query suites: one pinned query (`sql`) over one pinned fixture (`tables`), read columnar
 * and plain. The query string, the fixture, and the expected rows stay in each suite; the suite
 * count and the test names stay one per query.
 */
trait TpchQuerySuite extends SqlBatch:
  this: Suite =>

  /** The pinned query string. */
  protected def sql: String

  /** The pinned input fixture. */
  protected def tables: Map[String, Dataset[Row]]

  /** The query's rows under the given execution mode. */
  protected def cells(columnar: Boolean): List[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case QueryResult.Rows(result) => result.collect().toList.map(_.cells)
      case QueryResult.Value(Some(_), _) => fail("expected rows")
      case QueryResult.Value(None, _) => fail("expected a scalar value")
