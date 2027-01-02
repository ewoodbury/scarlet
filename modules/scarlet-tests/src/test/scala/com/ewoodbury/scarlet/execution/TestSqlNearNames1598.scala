package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.Sql

/** Assignment 1598, part 3: an unknown name names the closest known one. */
final class TestSqlNearNames1598 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector(1, 2, 3).map(Cell.Int32.apply)),
        input("s", ColumnKind.Utf8, Vector(Cell.Utf8("a"), Cell.Utf8("b"), Cell.Null)),
        input("d", ColumnKind.Date, Vector(Cell.Date(19723), Cell.Date(19724), Cell.Null)),
        input("n_name", ColumnKind.Utf8, Vector(Cell.Utf8("x"), Cell.Utf8("y"), Cell.Null)),
        input("n_nationkey", ColumnKind.Int32, Vector(1, 2, 3).map(Cell.Int32.apply)),
      ),
      2,
    ),
  )

  private def errorOf(sql: String): String =
    val thrown = the[IllegalArgumentException] thrownBy { val _ = Sql.run(sql, tables) }
    thrown.getMessage

  "a column typo" should "suggest the closest column and list the columns" in {
    errorOf("select n_nam from t") shouldBe
      "column n_nam is not in the table. Did you mean n_name? The table has columns: k, s, d, n_name, n_nationkey."
    errorOf("select kk from t") should include("Did you mean k?")
  }

  "a distant name" should "keep the plain message" in {
    errorOf("select zz from t") shouldBe "column zz is not in the table"
  }

  "a table typo" should "suggest the closest table" in {
    errorOf("select k from tt") shouldBe "table tt is not registered. Did you mean t?"
  }

  "a distant table" should "keep the plain message" in {
    errorOf("select k from zz") shouldBe "table zz is not registered"
  }
