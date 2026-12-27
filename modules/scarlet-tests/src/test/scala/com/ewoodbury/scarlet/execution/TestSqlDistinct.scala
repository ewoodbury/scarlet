package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * SQL SELECT DISTINCT of the select list lowers onto Executor through Rel.Distinct. Results match
 * optimize off, the row path, and a small DuckDB oracle. DISTINCT ON still names the node.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlDistinct extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "a select distinct" should "keep each value once and lower" in {
    val sql = "select distinct id from dups order by id"
    val expected = List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
    agreePaths(sql, expected, tables) should include("WideDistinct")
  }

  "a select distinct of two columns" should "keep each pair once" in {
    val sql = "select distinct id, name from pairs order by id, name"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Utf8("a")),
        Vector(Cell.Int32(1), Cell.Utf8("b")),
        Vector(Cell.Int32(2), Cell.Utf8("a")),
      ),
      tables,
    ) should include("WideDistinct")
  }

  "a select distinct that drops a column" should "dedupe the projected list" in {
    val sql = "select distinct id from pairs order by id"
    val (columnar, shape) = duckPaths(sql, tables, rowPath = false)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
    shape should include("WideDistinct")
    shape should include("WideProject")
  }

  "a select distinct of nulls" should "count one null and one present value" in {
    val sql = "select distinct id from nullable_ids"
    counted(sql, nullable) shouldBe 2L
  }

  "a select distinct of two columns" should "count each pair" in {
    val sql = "select distinct id, name from pairs"
    counted(sql, tables) shouldBe 3L
  }

  "a select distinct of nulls" should "keep one null" in {
    val sql = "select distinct id from nullable_ids order by id"
    val (columnar, _) = duckPaths(sql, nullable, rowPath = false)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Null))
  }

  "a select distinct with a limit" should "keep the first ordered rows" in {
    val sql = "select distinct id from dups order by id limit 2"
    val (columnar, shape) = rows(sql, tables, optimize = true)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape should include("WideLimit")
    shape should include("WideDistinct")
  }

  "a select distinct of a partitioned scan" should "keep each value once" in {
    val sql = "select distinct id from split_ids order by id"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
      ),
      split,
    ) should include("WideDistinct")
  }

  "a derived select distinct" should "keep each value once" in {
    val sql = "select n from (select distinct id as n from dups) t order by n"
    val (columnar, shape) = duckPaths(sql, tables, rowPath = false)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
    shape should include("WideDistinct")
  }

  "distinct on" should "name the node" in {
    refused("select distinct on (id) id from dups", "DISTINCT", tables)
  }

  "a select distinct ordered by a dropped column" should "name the node" in {
    refused("select distinct id from pairs order by name", "ORDER BY", tables)
  }

  private def counted(
      sql: String,
      input: Map[String, Dataset[Row]],
  ): Long =
    EngineConfig.set(base)
    Sql.run(sql, input) match
      case QueryResult.Rows(result) =>
        val rows = result.collect()
        result.count() shouldBe rows.size.toLong
        rows.size.toLong
      case QueryResult.Value(Some(_), _) => fail("expected rows")

      case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def tables: Map[String, Dataset[Row]] =
    Map(
      "dups" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 1, 3, 2))),
        1,
      ),
      "pairs" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 1, 1, 2)),
          WideInput.strings("name", Array("a", "b", "a", "a")),
        ),
        1,
      ),
    )

  private def nullable: Map[String, Dataset[Row]] =
    Map(
      "nullable_ids" -> DatasetPlans.ofColumns(
        Vector(WideInput.nullableInts("id", Array(1, 0, 1, 0), Array(true, false, true, false))),
        1,
      ),
    )

  private def split: Map[String, Dataset[Row]] =
    Map(
      "split_ids" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 1, 3, 2, 3))),
        2,
      ),
    )
