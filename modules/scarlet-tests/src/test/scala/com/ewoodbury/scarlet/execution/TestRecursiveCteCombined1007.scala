package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Recursive CTEs combined with joins, `UNION`, NULLs and duplicates, compared against DuckDB
 * through [[SqlQueryCheck.duckPaths]] (optimize on/off, row path, DuckDB oracle). Covers a
 * recursive step joining a second table, a tree with multiple parents, `UNION` versus
 * `UNION ALL`, NULL and duplicate anchors, an empty anchor, filters and CASE in the recursive
 * step, aggregates over the recursive result, and a column list on the recursive name.
 *
 * Four shapes are refused by name instead of answered: a scalar (no-FROM) seed, distinct
 * `UNION`, a CASE in the recursive step's filter, and a second CTE naming the recursive one.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestRecursiveCteCombined1007 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def ints(values: Int*): List[Vector[Cell]] =
    values.toList.map(v => Vector(Cell.Int32(v)))

  private def expect(
      sql: String,
      expected: List[Vector[Cell]],
      input: Map[String, Dataset[Row]],
  ): Unit =
    val (columnar, _) = duckPaths(sql, input)
    columnar shouldBe expected

  private val tables: Map[String, Dataset[Row]] = Map(
    "ids" -> DatasetPlans.ofColumns(
      Vector(WideInput.ints("id", Array(1, 2, 3, 4, 5, 6))),
      1,
    ),
    "edges" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("parent", Array(1, 1, 2, 3, 4, 5)),
        WideInput.ints("child", Array(2, 3, 4, 4, 5, 6)),
      ),
      1,
    ),
    "labels" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 3, 4, 5, 6)),
        WideInput.ints("w", Array(10, 20, 30, 40, 50, 60)),
      ),
      1,
    ),
    "dups" -> DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1, 1, 2))),
      1,
    ),
    "start" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2)),
        WideInput.nullableInts("v", Array(0, 10), Array(false, true)),
      ),
      1,
    ),
  )

  "a recursive step joining a second table" should "walk the tree, keeping duplicate children" in {
    expect(
      """with recursive t as (
        |  select child from edges where parent = 1
        |  union all
        |  select e.child from edges e join t on e.parent = t.child
        |) select child from t order by child""".stripMargin,
      ints(2, 3, 4, 4, 5, 5, 6, 6),
      tables,
    )
  }

  "a recursive step joining a second table by the next id" should "step only through joined rows" in {
    expect(
      """with recursive t as (
        |  select id, id + 1 as next_id from ids where id = 1
        |  union all
        |  select next.id, next.id + 1 as next_id from ids next join t on next.id = t.next_id
        |    where t.id < 4
        |) select id from t order by id""".stripMargin,
      ints(1, 2, 3, 4),
      tables,
    )
  }

  "a recursive result joined to another table" should "match on the recursive key" in {
    expect(
      """with recursive t as (
        |  select id from ids where id = 1
        |  union all
        |  select id + 1 from t where id < 5
        |) select t.id, l.w from t join labels l on l.k = t.id order by t.id""".stripMargin,
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int32(30)),
        Vector(Cell.Int32(4), Cell.Int32(40)),
        Vector(Cell.Int32(5), Cell.Int32(50)),
      ),
      tables,
    )
  }

  "a null column in the anchor" should "carry the null through every step" in {
    expect(
      """with recursive t as (
        |  select id, v from start
        |  union all
        |  select id + 1, v from t where id < 3
        |) select id, v from t order by id""".stripMargin,
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(10)),
        Vector(Cell.Int32(3), Cell.Null),
      ),
      tables,
    )
  }

  "duplicate rows in the anchor" should "each walk their own copies" in {
    expect(
      """with recursive t as (
        |  select k as id from dups where k <= 1
        |  union all
        |  select id + 1 from t where id < 3
        |) select id from t order by id""".stripMargin,
      ints(1, 1, 2, 2, 3, 3),
      tables,
    )
  }

  "an anchor with several seeds" should "walk from each seed" in {
    expect(
      """with recursive t as (
        |  select id from ids where id <= 2
        |  union all
        |  select id + 1 from t where id < 4
        |) select id from t order by id""".stripMargin,
      ints(1, 2, 2, 3, 3, 4, 4),
      tables,
    )
  }

  "an anchor that returns no rows" should "produce an empty result" in {
    expect(
      """with recursive t as (
        |  select id from ids where id = 99
        |  union all
        |  select id + 1 from t where id < 5
        |) select id from t order by id""".stripMargin,
      List.empty,
      tables,
    )
  }

  "an empty recursive tree" should "produce an empty result" in {
    expect(
      """with recursive t as (
        |  select child from edges where parent = 99
        |  union all
        |  select e.child from edges e join t on e.parent = t.child
        |) select child from t order by child""".stripMargin,
      List.empty,
      tables,
    )
  }

  "aggregates over the recursive result" should "fold the walked rows" in {
    expect(
      """with recursive t as (
        |  select id from ids where id = 1
        |  union all
        |  select id + 1 from t where id < 5
        |) select count(*), min(id), max(id) from t""".stripMargin,
      List(Vector(Cell.Int64(5), Cell.Int32(1), Cell.Int32(5))),
      tables,
    )
    expect(
      """with recursive t as (
        |  select id from ids where id = 99
        |  union all
        |  select id + 1 from t where id < 5
        |) select count(*), min(id), max(id) from t""".stripMargin,
      List(Vector(Cell.Int64(0), Cell.Null, Cell.Null)),
      tables,
    )
  }

  "a CASE in the recursive step's select list" should "choose the step" in {
    expect(
      """with recursive t as (
        |  select id from ids where id = 1
        |  union all
        |  select case when id < 3 then id + 1 else id + 2 end from t where id < 6
        |) select id from t order by id""".stripMargin,
      ints(1, 2, 3, 5, 7),
      tables,
    )
  }

  "a column list on the recursive name" should "rename the seed column" in {
    expect(
      """with recursive t(x) as (
        |  select id from ids where id = 1
        |  union all
        |  select x + 1 from t where x < 4
        |) select x from t order by x""".stripMargin,
      ints(1, 2, 3, 4),
      tables,
    )
  }

  "a distinct UNION" should "be refused by name" in {
    // DuckDB removes duplicates and answers 2, 3, 4, 5, 6. SqlRecursive keeps only UNION ALL.
    refused(
      """with recursive t as (
        |  select child from edges where parent = 1
        |  union
        |  select e.child from edges e join t on e.parent = t.child
        |) select child from t order by child""".stripMargin,
      "a recursive with must be union all",
      tables,
    )
  }

  "a scalar seed" should "be refused by name" in {
    // DuckDB answers 1, 2, 3, 4, 5. A no-FROM select is refused outside SqlRecursive.
    refused(
      """with recursive t as (
        |  select 1 as id
        |  union all
        |  select id + 1 from t where id < 5
        |) select id from t order by id""".stripMargin,
      "that SQL syntax is not supported",
      tables,
    )
  }

  "a CASE in the recursive step's filter" should "be refused by name" in {
    // DuckDB answers 1, 2, 3, 4. The filter goes through SqlFrom, outside SqlRecursive.
    refused(
      """with recursive t as (
        |  select id from ids where id = 1
        |  union all
        |  select id + 1 from t where case when id % 2 = 0 then id < 4 else id < 6 end
        |) select id from t order by id""".stripMargin,
      "CASE is not supported",
      tables,
    )
  }

  "a later CTE naming the recursive one" should "be refused by name" in {
    // DuckDB answers 11, 12, 13, 14. SqlWith keeps one name for a recursive WITH.
    refused(
      """with recursive t as (
        |  select id from ids where id = 1
        |  union all
        |  select id + 1 from t where id < 4
        |), u as (select id + 10 as m from t)
        |select m from u order by m""".stripMargin,
      "a recursive with has one name",
      tables,
    )
  }
