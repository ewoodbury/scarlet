package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * An uncorrelated `IN` / `NOT IN` subquery whose own `WHERE` compares an inner column, when the
 * subquery reads the same table name as the outer query. The inner filter stays inner; only a real
 * outer reference is a correlation. Every query runs through [[SqlQueryCheck.duckPaths]]: optimize
 * on and off, the row path, and the DuckDB oracle on the same table.
 */
final class TestInSubqueryInnerFilter802 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "k",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(1),
              Cell.Int32(2),
              Cell.Int32(3),
              Cell.Int32(4),
              Cell.Int32(5),
              Cell.Int32(6),
              Cell.Int32(7),
            ),
          ),
          input(
            "i",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(1),
              Cell.Int32(-1),
              Cell.Int32(0),
              Cell.Int32(2),
              Cell.Null,
              Cell.Int32(3),
              Cell.Int32(-2),
            ),
          ),
          input(
            "j",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(10),
              Cell.Int32(20),
              Cell.Int32(30),
              Cell.Int32(40),
              Cell.Int32(50),
              Cell.Int32(60),
              Cell.Int32(70),
            ),
          ),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "inner WHERE filter" should "stay inner for IN and NOT IN" in {
    agree("select k from w where k in (select k from w where i > 0) order by k")
    agree("select k from w where k not in (select k from w where i > 0) order by k")
  }

  it should "filter on the selected key and on other columns" in {
    agree("select k from w where k in (select k from w where i = 3) order by k")
    agree("select k from w where k in (select k from w where k > 2) order by k")
    agree("select k from w where i in (select i from w where i > 0) order by k")
    agree("select k from w where j in (select j from w where k < 3) order by k")
  }

  it should "keep AND-ed inner filters and IS NULL" in {
    agree("select k from w where k in (select k from w where i > 0 and k < 5) order by k")
    agree("select k from w where k in (select k from w where i is null) order by k")
    agree("select k from w where k in (select k from w where i is not null) order by k")
  }

  "an aliased subquery" should "keep matching as before" in {
    agree("select k from w a where a.k in (select k from w b where b.i > 0) order by k")
    agree("select k from w where k in (select k from w) order by k")
  }

  "a correlated IN" should "keep its equi-link behavior" in {
    agree("select k from w a where a.k in (select k from w b where b.i = a.i) order by k")
    agree("select k from w a where a.k not in (select k from w b where b.i = a.i) order by k")
  }
