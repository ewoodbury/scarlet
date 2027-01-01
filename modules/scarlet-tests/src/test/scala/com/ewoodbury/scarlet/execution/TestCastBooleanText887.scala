package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Assignment 887: `CAST` between boolean and text. Text casts to boolean for `true`/`false`,
 * `t`/`f`, `1`/`0`, `yes`/`no` in any case; invalid text fails in `CAST` and becomes null in
 * `TRY_CAST`. A boolean casts to `varchar` as `true`/`false`. Every agreeing query runs through
 * [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and the DuckDB oracle.
 */
final class TestCastBooleanText887 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "id",
          ColumnKind.Int32,
          Vector(1, 2, 3, 4, 5, 6, 7, 8, 9, 10).map(Cell.Int32.apply),
        ),
        input(
          "s",
          ColumnKind.Utf8,
          Vector(
            Option("true"),
            Option("false"),
            Option("t"),
            Option("f"),
            Option("1"),
            Option("0"),
            Option("TRUE"),
            Option("yes"),
            None,
            Option("maybe"),
          ).map(v => v.map(Cell.Utf8.apply).getOrElse(Cell.Null)),
        ),
        input(
          "b",
          ColumnKind.Bool,
          Vector(
            Option(true),
            Option(false),
            Option(true),
            None,
            Option(false),
            Option(true),
            Option(false),
            Option(true),
            Option(false),
            Option(false),
          ).map(v => v.map(Cell.Bool.apply).getOrElse(Cell.Null)),
        ),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "CAST of a text literal to boolean" should "match DuckDB" in {
    agree(
      "select cast('true' as boolean), cast('false' as boolean), cast('t' as boolean), " +
        "cast('f' as boolean), cast('1' as boolean), cast('0' as boolean), " +
        "cast('TRUE' as boolean), cast('False' as boolean), cast('yes' as boolean), " +
        "cast('no' as boolean) from t where id = 1",
    )
    refusedAtCollect(
      "select cast('maybe' as boolean) from t where id = 1",
      "is not a BOOLEAN",
      tables,
    )
  }

  "CAST of a text column to boolean" should "match DuckDB, nulls included" in {
    agree("select id, cast(s as boolean) from t where id < 10 order by id")
    refusedAtCollect("select cast(s as boolean) from t where id = 10", "is not a BOOLEAN", tables)
  }

  "TRY_CAST of text to boolean" should "null bad text instead of failing" in {
    agree("select id, try_cast(s as boolean) from t order by id")
    agree(
      "select try_cast('maybe' as boolean), try_cast('t' as boolean), try_cast('0' as boolean) " +
        "from t where id = 1",
    )
  }

  "CAST of a boolean to varchar" should "match DuckDB, nulls included" in {
    agree("select id, cast(b as varchar) from t order by id")
    agree("select cast(true as varchar), cast(false as varchar) from t where id = 1")
  }

  "CAST of a boolean to boolean" should "be the identity" in {
    agree("select id, cast(b as boolean) from t order by id")
    agree("select cast(true as boolean), cast(false as boolean) from t where id = 1")
  }

  "CAST of NULL to boolean" should "be a typed null" in {
    agree("select cast(null as boolean), try_cast(null as boolean) from t where id = 1")
  }
