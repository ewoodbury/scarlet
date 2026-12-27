package com.ewoodbury.scarlet.sql

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{Cell, ColumnKind, Row, ScarletUnsupportedFailure}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Regression coverage for the SQL deslop pass: null literal comparisons, Float32 scalar subquery
 * kind preservation, and correlated scalars whose value kind is not numeric.
 */
class TestSqlDeslop extends AnyFunSuite with Matchers:

  ExecutionModuleSupport.initialize()

  private val outer: Dataset[Row] = Dataset.fromColumns(Vector(Column.int32("id", Array(1, 2))))

  private def cells(sql: String, tables: Map[String, Dataset[Row]]): List[Vector[Cell]] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")

      case QueryResult.Value(None, _) => fail("expected a scalar value")
  test("a comparison with a null literal is unknown and filters every row") {
    val tables = Map("t" -> outer)
    cells("select id from t where id = null", tables) shouldBe List.empty[Vector[Cell]]
    cells("select id from t where null = id", tables) shouldBe List.empty[Vector[Cell]]
    cells("select id from t where id <> null", tables) shouldBe List.empty[Vector[Cell]]
  }

  test("a scalar subquery keeps Float32 for a present and a missing value") {
    val one = Dataset.fromColumns(Vector(Column.float32("f", Array(1.5f))))
    val empty = Dataset.fromColumns(Vector(Column.float32("f", Array.empty[Float])))
    cells(
      "select (select f from one) as x from t limit 1",
      Map("t" -> outer, "one" -> one),
    ) shouldBe List(Vector(Cell.Float32(1.5f)))

    val result = Sql.run(
      "select (select f from empty) as x from t limit 1",
      Map("t" -> outer, "empty" -> empty),
    )
    result match
      case QueryResult.Value(None, _) => fail("expected a scalar value")
      case QueryResult.Rows(rows) =>
        val row = rows.collect().headOption.getOrElse(fail("expected a row"))
        row.fields.map(_.kind) shouldBe Vector(ColumnKind.Float32)
        row.cells shouldBe Vector(Cell.Null)
      case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
  }

  test("a correlated scalar returns a null of a non-numeric value kind") {
    val inner = Dataset.fromColumns(
      Vector(
        Column.int32("k", Array(1)),
        Column.utf8("s", Array("x")),
      ),
    )
    val tables = Map("t" -> outer, "i" -> inner)
    cells(
      "select t.id, (select i.s from i where i.k = t.id) as label from t order by t.id",
      tables,
    ) shouldBe List(
      Vector(Cell.Int32(1), Cell.Utf8("x")),
      Vector(Cell.Int32(2), Cell.Null),
    )
  }

  test("a correlated scalar of a date, timestamp, or time refuses by name") {
    val cases = List(
      ("d", Column.date("d", Array(0)), "Date"),
      ("ts", Column.timestamp("ts", Array(0L)), "Timestamp"),
      ("tm", Column.time("tm", Array(0L)), "Time"),
    )
    cases.foreach { (name, column, kindName) =>
      val inner = Dataset.fromColumns(Vector(Column.int32("k", Array(1)), column))
      val thrown = the[ScarletUnsupportedFailure] thrownBy cells(
        s"select t.id, (select i.$name from i where i.k = t.id) as v from t order by t.id",
        Map("t" -> outer, "i" -> inner),
      )
      thrown.getMessage shouldBe s"correlation of $kindName is not supported"
    }
  }
