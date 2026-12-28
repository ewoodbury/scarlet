package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Differential SQL correctness suite against the DuckDB oracle. Fixtures carry NULLs off row 0,
 * duplicate join keys, all-null columns, decimal precision/scale edges, negative numbers, and
 * multi-byte UTF-8 strings. Every query runs through [[SqlQueryCheck.duckPaths]]: optimize on and
 * off, the row path, and DuckDB on the same tables. Queries are ordered deterministically (unique
 * tiebreakers) so row order is part of the comparison.
 */
final class TestSqlDuckDbOracle extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private def edge: Map[String, Dataset[Row]] =
    Map(
      "edge" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "id",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(1),
              Cell.Int32(2),
              Cell.Int32(3),
              Cell.Int32(4),
              Cell.Int32(5),
              Cell.Int32(6),
            ),
          ),
          input(
            "val",
            ColumnKind.Int64,
            Vector(
              Cell.Int64(10),
              Cell.Null,
              Cell.Int64(-3),
              Cell.Int64(10),
              Cell.Null,
              Cell.Int64(7),
            ),
          ),
          input(
            "label",
            ColumnKind.Utf8,
            Vector(
              Cell.Utf8("apple"),
              Cell.Utf8("banana"),
              Cell.Null,
              Cell.Utf8("éclair"),
              Cell.Utf8("e\u0301clair"),
              Cell.Utf8(""),
            ),
          ),
          input(
            "amount",
            ColumnKind.Decimal(10, 2),
            Vector(
              Cell.Decimal(10, 2, 1234),
              Cell.Decimal(10, 2, -50),
              Cell.Null,
              Cell.Decimal(10, 2, 999999999),
              Cell.Decimal(10, 2, 0),
              Cell.Null,
            ),
          ),
          input(
            "flag",
            ColumnKind.Bool,
            Vector(
              Cell.Bool(true),
              Cell.Bool(false),
              Cell.Null,
              Cell.Bool(true),
              Cell.Bool(false),
              Cell.Null,
            ),
          ),
        ),
        2,
      ),
      "pairs" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "a",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Int32(1), Cell.Null, Cell.Int32(2), Cell.Null),
          ),
          input(
            "b",
            ColumnKind.Utf8,
            Vector(Cell.Utf8("x"), Cell.Null, Cell.Utf8("y"), Cell.Utf8("x"), Cell.Null),
          ),
          input(
            "v",
            ColumnKind.Int64,
            Vector(Cell.Int64(10), Cell.Int64(20), Cell.Int64(30), Cell.Int64(40), Cell.Int64(50)),
          ),
        ),
        2,
      ),
      "allnull" -> DatasetPlans.ofColumns(
        Vector(
          input("k", ColumnKind.Int32, Vector(Cell.Null, Cell.Null, Cell.Null)),
          input(
            "v",
            ColumnKind.Int64,
            Vector(Cell.Int64(1), Cell.Int64(2), Cell.Int64(3)),
          ),
        ),
        2,
      ),
      "empty" -> DatasetPlans.ofColumns(
        Vector(
          input("id", ColumnKind.Int32, Vector.empty),
          input("val", ColumnKind.Int64, Vector.empty),
        ),
        1,
      ),
      "keys" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "k",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Int32(1), Cell.Null, Cell.Int32(3), Cell.Int32(3)),
          ),
          input(
            "v",
            ColumnKind.Int64,
            Vector(
              Cell.Int64(100),
              Cell.Int64(200),
              Cell.Int64(300),
              Cell.Int64(400),
              Cell.Int64(500),
            ),
          ),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, edge)
    val _ = scarlet

  /** Ungrouped aggregate queries return one row, or a scalar `Value` for a lone count. */
  private def agreeScalar(sql: String): Unit =
    val fromDuck = DuckConformance.query(sql, edge, Set.empty)
    fromDuck should have length 1
    val fromScarlet = Sql.run(sql, edge) match
      case QueryResult.Value(Some(value), _) => List(Vector(Cell.Int64(value)))
      case QueryResult.Value(None, _) => fail("expected a scalar value")
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
    sameRows(fromScarlet, fromDuck) shouldBe true

  "WHERE three-valued logic" should "drop null comparisons" in {
    agree("select id from edge where val > 5 order by id")
  }

  it should "keep IS NULL rows" in {
    agree("select id from edge where val is null order by id")
  }

  it should "match DuckDB on IS NOT NULL with a comparison" in {
    agree("select id from edge where val is not null and val < 0 order by id")
  }

  // Bare boolean columns and boolean equality are outside Scarlet's closed SQL set
  // ("that SQL syntax is not supported"); the fixture still exercises null flags via IS NULL.
  it should "match DuckDB on IS NULL for a boolean column" in {
    agree("select id from edge where flag is null order by id")
  }

  it should "match DuckDB on LIKE and NOT LIKE" in {
    agree("select id from edge where label like 'a%' order by id")
    agree("select id from edge where label like '%clair' order by id")
    agree("select id from edge where label not like 'a%' order by id")
  }

  it should "match DuckDB on BETWEEN" in {
    agree("select id from edge where val between -3 and 7 order by id")
  }

  it should "match DuckDB on grouped aggregates, HAVING, and COUNT(DISTINCT)" in {
    agree(
      "select label, count(*) as c from edge where label is not null group by label order by label",
    )
    agree(
      "select val, count(*) as c from edge where val is not null group by val order by val",
    )
    agree(
      "select label, count(*) as c from edge group by label having count(*) > 1 order by label",
    )
    agreeScalar("select count(distinct val) as d from edge")
    agreeScalar("select count(distinct label) as d from edge")
    agreeScalar(
      "select count(*) as n, sum(val) as s, avg(val) as a, min(val) as lo, max(val) as hi from edge",
    )
    agreeScalar("select sum(amount) as s, min(amount) as lo, max(amount) as hi from edge")
  }

  it should "keep a null-key group on a numeric key" in {
    agree("select k, count(*) as c, sum(v) as s from keys group by k order by k")
    agree("select k, count(*) as c, sum(v) as s from keys group by k order by c desc, k")
  }

  it should "keep a null-key group on a string key" in {
    agree("select label, count(*) as c from edge group by label order by label")
    agree(
      "select label, count(*) as c, min(id) as lo from edge group by label order by c desc, label",
    )
  }

  it should "keep null components on a composite key" in {
    agree("select a, b, count(*) as c, sum(v) as s from pairs group by a, b order by a, b")
    agree("select a, b, count(*) as c, sum(v) as s from pairs group by a, b order by s desc, a, b")
  }

  it should "emit one null-key group when every key is null" in {
    agree("select k, count(*) as c, sum(v) as s from allnull group by k order by k")
  }

  it should "match DuckDB on ungrouped aggregates over an empty table" in {
    agreeScalar(
      "select count(*) as n, sum(val) as s, avg(val) as a, min(val) as lo, max(val) as hi from empty",
    )
    agreeScalar("select count(distinct val) as d from empty")
  }

  it should "match DuckDB on an inner join with duplicate and null keys" in {
    agree(
      "select edge.id, keys.v from edge join keys on edge.id = keys.k order by edge.id, keys.v",
    )
  }

  it should "match DuckDB on a left join from the edge side" in {
    agree(
      "select edge.id, keys.v from edge left join keys on edge.id = keys.k order by edge.id, keys.v",
    )
  }

  it should "match DuckDB on a left join from the keys side" in {
    agree(
      "select keys.k, keys.v from keys left join edge on keys.k = edge.id order by keys.v",
    )
  }

  it should "match DuckDB on EXISTS and NOT EXISTS" in {
    agree(
      "select id from edge where exists (select 1 from keys where keys.k = edge.id) order by id",
    )
    agree(
      "select id from edge where not exists (select 1 from keys where keys.k = edge.id) order by id",
    )
  }

  it should "match DuckDB on ORDER BY with LIMIT and OFFSET" in {
    agree("select id, val from edge where val is not null order by val desc, id limit 2 offset 1")
    agree("select id from edge order by id desc limit 3")
    agree("select id from edge order by id limit 2 offset 4")
  }

  "a scalar query" should "match DuckDB through the value path" in {
    Sql.run("select count(*) as n from edge", edge) match
      case QueryResult.Value(Some(value), _) => value shouldBe 6L
      case QueryResult.Value(None, _) => fail("expected a scalar value")
      case QueryResult.Rows(_) => fail("expected a scalar value")
    DuckConformance.query("select count(*) as n from edge", edge, Set.empty) shouldBe
      List(Vector(Cell.Int64(6)))
  }
