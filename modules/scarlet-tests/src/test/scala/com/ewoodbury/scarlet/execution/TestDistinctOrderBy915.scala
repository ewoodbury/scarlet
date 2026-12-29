package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * SELECT DISTINCT with ORDER BY on an unselected column is refused with ORDER BY named, rather
 * than returning an arbitrary representative. Selected aliases, ordinals, and expressions over
 * selected columns work and match DuckDB.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestDistinctOrderBy915 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "a distinct ordered by a selected column" should "match DuckDB" in {
    val sql = "select distinct id from pairs order by id desc"
    agreePaths(sql, List(Vector(Cell.Int32(2)), Vector(Cell.Int32(1))), tables) should
      include("WideDistinct")
  }

  "a distinct ordered by an alias" should "match DuckDB" in {
    val sql = "select distinct id as n from pairs order by n desc"
    agreePaths(sql, List(Vector(Cell.Int32(2)), Vector(Cell.Int32(1))), tables) should
      include("WideDistinct")
  }

  "a distinct ordered by an ordinal" should "match DuckDB" in {
    val sql = "select distinct id from pairs order by 1 desc"
    agreePaths(sql, List(Vector(Cell.Int32(2)), Vector(Cell.Int32(1))), tables) should
      include("WideDistinct")
  }

  "a distinct ordered by an expression over a selected column" should "match DuckDB" in {
    val sql = "select distinct id from pairs order by id + 0 desc"
    agreePaths(sql, List(Vector(Cell.Int32(2)), Vector(Cell.Int32(1))), tables) should
      include("WideDistinct")
    val fn = "select distinct id from pairs order by abs(id) desc"
    agreePaths(fn, List(Vector(Cell.Int32(2)), Vector(Cell.Int32(1))), tables) should
      include("WideDistinct")
  }

  "a distinct of two columns ordered by both" should "match DuckDB" in {
    val sql = "select distinct id, name from pairs order by id, name desc"
    agreePaths(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Utf8("b")),
        Vector(Cell.Int32(1), Cell.Utf8("a")),
        Vector(Cell.Int32(2), Cell.Utf8("a")),
      ),
      tables,
    ) should include("WideDistinct")
  }

  "a distinct ordered by an unselected column" should "name ORDER BY" in {
    refused("select distinct id from pairs order by name", "ORDER BY", tables)
    refused("select distinct id from pairs order by pairs.name", "ORDER BY", tables)
  }

  "a distinct ordered by a function of an unselected column" should "name ORDER BY" in {
    refused("select distinct id from pairs order by upper(name)", "ORDER BY", tables)
    refused("select distinct id from pairs order by length(name)", "ORDER BY", tables)
  }

  "a distinct ordered by an out of range ordinal" should "name ORDER BY" in {
    refused("select distinct id from pairs order by 2", "ORDER BY", tables)
  }

  "a distinct ordered by an aggregate" should "name ORDER BY" in {
    refused("select distinct id from pairs order by count(*)", "ORDER BY", tables)
  }

  "a distinct ordered by a selected key then an unselected one" should "name ORDER BY" in {
    refused("select distinct id from pairs order by id, length(name)", "ORDER BY", tables)
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "pairs" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 1, 1, 2)),
          WideInput.strings("name", Array("a", "b", "a", "a")),
        ),
        1,
      ),
    )
