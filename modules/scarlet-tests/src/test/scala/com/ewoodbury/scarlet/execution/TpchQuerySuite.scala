package com.ewoodbury.scarlet.execution

import org.scalatest.Suite

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{Cell, ScarletConf, WideRow}
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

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
  protected def tables: Map[String, DistCollection[WideRow]]

  /** The query's rows under the given execution mode. */
  protected def cells(columnar: Boolean): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(result) => result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail("expected rows")
