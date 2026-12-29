package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * VALUES lists in FROM, with and without an alias column list. Rows match optimize off, the row
 * path, and the DuckDB oracle, including nulls and mixed numeric kinds across rows.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestValuesInFrom900 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "a values list with alias columns" should "match DuckDB" in {
    val sql = "select x, y from (values (1, 'a'), (2, NULL)) t(x, y) order by x"
    agreePaths(
      sql,
      List(Vector(Cell.Int32(1), Cell.Utf8("a")), Vector(Cell.Int32(2), Cell.Null)),
      tables,
    )
  }

  "a values list named by qualified columns" should "match DuckDB" in {
    val sql = "select t.x, t.y from (values (1, 'a'), (2, 'b')) t(x, y) order by t.x"
    agreePaths(
      sql,
      List(Vector(Cell.Int32(1), Cell.Utf8("a")), Vector(Cell.Int32(2), Cell.Utf8("b"))),
      tables,
    )
  }

  "a values list without alias columns" should "match DuckDB" in {
    val sql = "select * from (values (1, 'a'), (2, NULL)) t order by 1"
    agreePaths(
      sql,
      List(Vector(Cell.Int32(1), Cell.Utf8("a")), Vector(Cell.Int32(2), Cell.Null)),
      tables,
    )
  }

  "a values list mixing int and long" should "widen to long" in {
    val sql = "select x, y from (values (1, 2), (10000000000, 3)) t(x, y) order by y"
    agreePaths(
      sql,
      List(Vector(Cell.Int64(1L), Cell.Int32(2)), Vector(Cell.Int64(10000000000L), Cell.Int32(3))),
      tables,
    )
  }

  "a values list mixing int and a fraction" should "widen to decimal" in {
    val sql = "select x, y from (values (1.5, 'a'), (2, 'b')) t(x, y) order by x"
    agreePaths(
      sql,
      List(
        Vector(Cell.Decimal(2, 1, 15L), Cell.Utf8("a")),
        Vector(Cell.Decimal(2, 1, 20L), Cell.Utf8("b")),
      ),
      tables,
    )
  }

  "a values list with a null first column" should "match DuckDB" in {
    val sql = "select x, y from (values (NULL, 'a'), (1, 'b')) t(x, y) order by y"
    agreePaths(
      sql,
      List(Vector(Cell.Null, Cell.Utf8("a")), Vector(Cell.Int32(1), Cell.Utf8("b"))),
      tables,
    )
  }

  "a values list joined to a table" should "match DuckDB" in {
    val sql =
      "select t.x, b.label from (values (1, 'a'), (2, 'b'), (9, 'z')) t(x, y) " +
        "join base b on b.id = t.x order by t.x"
    agreePaths(
      sql,
      List(Vector(Cell.Int32(1), Cell.Utf8("one")), Vector(Cell.Int32(2), Cell.Utf8("two"))),
      tables,
    )
  }

  "a values list left joined to a table" should "keep the unmatched row" in {
    val sql =
      "select t.x, b.label from (values (1, 'a'), (9, 'z')) t(x, y) " +
        "left join base b on b.id = t.x order by t.x"
    agreePaths(
      sql,
      List(Vector(Cell.Int32(1), Cell.Utf8("one")), Vector(Cell.Int32(9), Cell.Null)),
      tables,
    )
  }

  "a single column values list" should "match DuckDB" in {
    val sql = "select x from (values (1), (2), (3)) t(x) order by x"
    agreePaths(
      sql,
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3))),
      tables,
    )
  }

  "a values list filtered by where" should "match DuckDB" in {
    val sql = "select x, y from (values (1, 'a'), (2, 'b')) t(x, y) where x > 1"
    agreePaths(sql, List(Vector(Cell.Int32(2), Cell.Utf8("b"))), tables)
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "base" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3)),
          WideInput.strings("label", Array("one", "two", "three")),
        ),
        1,
      ),
    )
