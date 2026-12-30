package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 992: LATERAL subqueries with aggregation, filtering and outer joins, compared against
 * DuckDB through [[SqlQueryCheck.agreePaths]] (optimize on/off, row path, DuckDB oracle). Extends
 * the basic comma-form LATERAL coverage in 787: correlated bodies filtering an additional column
 * or selecting several columns, an uncorrelated body linked by a WHERE equality and filtered
 * further, and aggregation over the LATERAL result, over outer rows with zero, one and several
 * matches, duplicates and a null key. `JOIN LATERAL`, `LEFT JOIN LATERAL`, aggregate bodies and
 * bodies joining another table are refused by name (the join forms by `SqlFrom`, which is
 * lead-reserved), as recorded in the assignment's `## Results`.
 */
final class TestLateralAggregatedFiltered992 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  // keys: ids 1, 2, 3, 4, 1 (duplicate), null.
  private def keys: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput
        .nullableInts("id", Array(1, 2, 3, 4, 1, 0), Array(true, true, true, true, true, false)),
    ),
    1,
  )

  // hits: (1,10,a) (1,11,b) (2,20,a) (2,21,b) (4,40,a) (4,41,b) (4,42,c); no hits for id 3.
  private def hits: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 1, 2, 2, 4, 4, 4)),
      WideInput.ints("v", Array(10, 11, 20, 21, 40, 41, 42)),
      WideInput.strings("w", Array("a", "b", "a", "b", "a", "b", "c")),
    ),
    1,
  )

  // extra: (1,x) (2,y) (4,z).
  private def extra: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 4)),
      WideInput.strings("tag", Array("x", "y", "z")),
    ),
    1,
  )

  private def tables: Map[String, Dataset[Row]] =
    Map("keys" -> keys, "hits" -> hits, "extra" -> extra)

  private def emptyKeys: Map[String, Dataset[Row]] =
    tables + ("keys_empty" -> DatasetPlans.ofColumns(
      Vector(WideInput.ints("id", Array.empty[Int])),
      1,
    ))

  private def refused(sql: String, message: String): Unit =
    val thrown = intercept[IllegalArgumentException](Sql.run(sql, tables))
    thrown.getMessage should include(message)

  "correlated LATERAL" should "match DuckDB for zero, one and several matches" in {
    agreePaths(
      """select o.id, h.v from keys o, lateral
        |  (select id, v from hits where hits.id = o.id) h order by o.id, h.v""".stripMargin,
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(11)),
        Vector(Cell.Int32(1), Cell.Int32(11)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(2), Cell.Int32(21)),
        Vector(Cell.Int32(4), Cell.Int32(40)),
        Vector(Cell.Int32(4), Cell.Int32(41)),
        Vector(Cell.Int32(4), Cell.Int32(42)),
      ),
      tables,
    )
  }

  "a LATERAL body filtering an additional column" should "match DuckDB" in {
    agreePaths(
      """select o.id, h.v, h.w from keys o, lateral
        |  (select id, v, w from hits where hits.id = o.id and hits.w = 'a') h
        |  order by o.id, h.v""".stripMargin,
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Utf8("a")),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Utf8("a")),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Utf8("a")),
        Vector(Cell.Int32(4), Cell.Int32(40), Cell.Utf8("a")),
      ),
      tables,
    )
  }

  "a LATERAL body selecting several columns" should "match DuckDB" in {
    agreePaths(
      """select o.id, h.v, h.w from keys o, lateral
        |  (select id, v, w from hits where hits.id = o.id) h order by o.id, h.v""".stripMargin,
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Utf8("a")),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Utf8("a")),
        Vector(Cell.Int32(1), Cell.Int32(11), Cell.Utf8("b")),
        Vector(Cell.Int32(1), Cell.Int32(11), Cell.Utf8("b")),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Utf8("a")),
        Vector(Cell.Int32(2), Cell.Int32(21), Cell.Utf8("b")),
        Vector(Cell.Int32(4), Cell.Int32(40), Cell.Utf8("a")),
        Vector(Cell.Int32(4), Cell.Int32(41), Cell.Utf8("b")),
        Vector(Cell.Int32(4), Cell.Int32(42), Cell.Utf8("c")),
      ),
      tables,
    )
  }

  "an uncorrelated LATERAL body linked in WHERE" should "match DuckDB" in {
    agreePaths(
      """select o.id, h.v from keys o, lateral (select id, v from hits) h
        |  where o.id = h.id and h.v > 15 order by o.id, h.v""".stripMargin,
      List(
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(2), Cell.Int32(21)),
        Vector(Cell.Int32(4), Cell.Int32(40)),
        Vector(Cell.Int32(4), Cell.Int32(41)),
        Vector(Cell.Int32(4), Cell.Int32(42)),
      ),
      tables,
    )
  }

  "aggregation over the LATERAL result" should "match DuckDB" in {
    agreePaths(
      """select count(*), sum(h.v) from keys o, lateral
        |  (select id, v from hits where hits.id = o.id) h""".stripMargin,
      List(Vector(Cell.Int64(9), Cell.Int64(206))),
      tables,
    )
  }

  "an empty outer input" should "produce no rows through LATERAL" in {
    agreePaths(
      """select o.id, h.v from keys_empty o, lateral
        |  (select id, v from hits where hits.id = o.id) h""".stripMargin,
      List.empty,
      emptyKeys,
    )
  }

  "JOIN and LEFT JOIN LATERAL" should "be refused by name" in {
    refused(
      "select o.id, h.v from keys o join lateral (select id, v from hits where hits.id = o.id) h on true",
      "JOIN is not supported",
    )
    refused(
      "select o.id, h.v from keys o left join lateral (select id, v from hits where hits.id = o.id) h on true",
      "JOIN is not supported",
    )
  }

  "an aggregate LATERAL body" should "be refused by name" in {
    refused(
      """select o.id, h.c, h.s from keys o, lateral
        |  (select hits.id, count(*) as c, sum(v) as s from hits where hits.id = o.id group by hits.id) h""".stripMargin,
      "an aggregate in a LATERAL body is not supported",
    )
  }

  "a LATERAL body joining another table" should "be refused by name" in {
    refused(
      """select o.id, h.v, h.tag from keys o, lateral
        |  (select hits.id, hits.v, extra.tag from hits join extra on extra.id = hits.id
        |    where hits.id = o.id) h""".stripMargin,
      "JOIN is not supported",
    )
  }
