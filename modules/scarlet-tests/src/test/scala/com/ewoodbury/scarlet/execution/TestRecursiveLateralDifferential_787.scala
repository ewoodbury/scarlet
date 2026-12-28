package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Recursive CTEs and LATERAL derived tables compared against DuckDB through [[DuckConformance]],
 * over optimize on, optimize off, and the row path. Duplicate rows kept by `UNION ALL`, several
 * recursive steps, null and string recursive columns, a recursive step joining a second table, and
 * lateral correlation keys that are null, match several rows, or match nothing.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestRecursiveLateralDifferential_787 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def ints(values: Int*): List[Vector[Cell]] =
    values.toList.map(v => Vector(Cell.Int32(v)))

  private def expect(
      sql: String,
      expected: List[Vector[Cell]],
      input: Map[String, Dataset[Row]],
  ): Unit =
    val (columnar, _) = duckPaths(sql, input)
    columnar shouldBe expected

  "a recursive union all with duplicate rows" should "keep every copy" in {
    val sql =
      """with recursive t as (
        |  select id from dups where id = 1
        |  union all
        |  select id + 1 as id from t where id < 3
        |)
        |select id from t order by id""".stripMargin
    expect(sql, ints(1, 1, 2, 2, 3, 3), tables)
  }

  "a recursive cte with several steps" should "walk four steps to five" in {
    val sql =
      """with recursive t as (
        |  select id from ids where id = 1
        |  union all
        |  select id + 1 as id from t where id < 5
        |)
        |select id from t order by id""".stripMargin
    expect(sql, ints(1, 2, 3, 4, 5), tables)
  }

  "a recursive cte with a null column" should "carry the null through every step" in {
    val sql =
      """with recursive t as (
        |  select id, v from start
        |  union all
        |  select id + 1 as id, v from t where id < 3
        |)
        |select id, v from t order by id""".stripMargin
    expect(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
      ),
      nullStart,
    )
  }

  "a recursive cte with a string column" should "follow the string chain" in {
    val sql =
      """with recursive t as (
        |  select s, n, n + 1 as next_n from labels where n = 1
        |  union all
        |  select next.s as s, next.n as n, next.n + 1 as next_n from t
        |    join labels next on next.n = t.next_n where t.n < 3
        |)
        |select s from t order by n""".stripMargin
    expect(
      sql,
      List(
        Vector(Cell.Utf8("a")),
        Vector(Cell.Utf8("b")),
        Vector(Cell.Utf8("c")),
      ),
      labels,
    )
  }

  "a recursive step that joins a second table" should "step only through the joined rows" in {
    val sql =
      """with recursive t as (
        |  select id, id + 1 as next_id from ids where id = 1
        |  union all
        |  select next.id as id, next.id + 1 as next_id from t
        |    join ids next on next.id = t.next_id where t.id < 3
        |)
        |select id from t order by id""".stripMargin
    expect(sql, ints(1, 2, 3), tables)
  }

  "a lateral with a null correlation key" should "match nothing for the null row" in {
    val sql =
      "select t.id from outer_keys d, lateral (select id from others where others.id = d.id) t " +
        "order by t.id"
    expect(sql, ints(1, 1, 2, 2), lateralTables)
  }

  "a lateral that returns several rows per outer row" should "emit each match" in {
    val sql =
      "select d.id, t.v from outer_ids d, " +
        "lateral (select v from hits where hits.id = d.id) t order by d.id, t.v"
    expect(
      sql,
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(11)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int32(30)),
      ),
      hitsTables,
    )
  }

  "a lateral with no match" should "emit no rows" in {
    val sql =
      "select t.id from missing d, " +
        "lateral (select id from others where others.id = d.id) t order by t.id"
    expect(sql, List.empty, lateralTables + ("missing" -> SqlTables.ints("id", Array(9))))
  }

  // ids: 1..5; dups: two copies of each of 1, 2, 3.
  private def tables: Map[String, Dataset[Row]] =
    Map(
      "ids" -> SqlTables.ints("id", Array(1, 2, 3, 4, 5)),
      "dups" -> SqlTables.ints("id", Array(1, 1, 2, 2, 3, 3)),
    )

  // start: one row, id 1 and v null.
  private def nullStart: Map[String, Dataset[Row]] =
    Map(
      "start" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1)),
          WideInput.nullableInts("v", Array(0), Array(false)),
        ),
        1,
      ),
    )

  // labels: (a, 1) (b, 2) (c, 3).
  private def labels: Map[String, Dataset[Row]] =
    Map(
      "labels" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.strings("s", Array("a", "b", "c")),
          WideInput.ints("n", Array(1, 2, 3)),
        ),
        1,
      ),
    )

  // outer_keys: 1, null, 2; others: 1, 2, 2, 4, 1.
  private def lateralTables: Map[String, Dataset[Row]] =
    Map(
      "outer_keys" -> DatasetPlans.ofColumns(
        Vector(WideInput.nullableInts("id", Array(1, 0, 2), Array(true, false, true))),
        1,
      ),
      "others" -> SqlTables.ints("id", Array(1, 2, 2, 4, 1)),
    )

  // outer_ids: 1, 2, 3, 4; hits: (1, 10) (1, 11) (2, 20) (3, 30).
  private def hitsTables: Map[String, Dataset[Row]] =
    Map(
      "outer_ids" -> SqlTables.ints("id", Array(1, 2, 3, 4)),
      "hits" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 1, 2, 3)),
          WideInput.ints("v", Array(10, 11, 20, 30)),
        ),
        1,
      ),
    )
