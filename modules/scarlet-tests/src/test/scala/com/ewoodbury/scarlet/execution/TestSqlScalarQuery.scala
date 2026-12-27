package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * An uncorrelated scalar runs once. Zero rows are null. Two or more rows fail the query. It may
 * sit in the select list, on one side of a compare, or as a `BETWEEN` bound.
 */
class TestSqlScalarQuery extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "a scalar in the select list" should "repeat the one value, including a null outer row" in {
    rows(
      "select id, (select max(n) from u) as top from t order by id",
      tables,
    ) shouldBe List(
      Vector(Cell.Int32(2), Cell.Int64(4L)),
      Vector(Cell.Int32(4), Cell.Int64(4L)),
      Vector(Cell.Null, Cell.Int64(4L)),
    )
  }

  "an aggregate over an empty input" should "be NULL for sum, min, and max, but zero for count" in {
    val input = table(1)(WideInput.ints("n", Array(2, 4)))
    for name <- Seq("sum", "min", "max") do
      Sql.run(s"select $name(n) from t where n > 9", input) match
        case QueryResult.Value(None, _) => ()
        case QueryResult.Value(Some(value), _) => fail(s"$name over an empty input gave $value")
        case QueryResult.Rows(_) => fail(s"expected a scalar for $name")
    Sql.run("select count(*) from t where n > 9", input) match
      case QueryResult.Value(Some(0L), _) => ()
      case other => fail(s"expected count 0, got $other")
    Sql.run("select sum(n) from t", input) match
      case QueryResult.Value(Some(6L), _) => ()
      case other => fail(s"expected sum 6, got $other")
  }

  "a scalar compare" should "keep the outer row that matches the one value" in {
    rows(
      """select id, case when id = (select n from u where n = 4) then 1 else 0 end as hit
        |from t order by id""".stripMargin,
      tables,
    ) shouldBe List(
      Vector(Cell.Int32(2), Cell.Int32(0)),
      Vector(Cell.Int32(4), Cell.Int32(1)),
      Vector(Cell.Null, Cell.Int32(0)),
    )
    rows(
      "select id from t where id = (select n from u where n = 4) order by id",
      tables,
    ) shouldBe List(Vector(Cell.Int32(4)))
  }

  "zero scalar rows" should "be null and match neither side" in {
    rows(
      "select id, (select n from u where n = 9) as hit from t order by id",
      tables,
    ) shouldBe List(
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(4), Cell.Null),
      Vector(Cell.Null, Cell.Null),
    )
    rows(
      "select id from t where id = (select n from u where n = 9) order by id",
      tables,
    ) shouldBe List.empty[Vector[Cell]]
    rows(
      """select id from t
        |where id between (select n from u where n = 9) and 3
        |order by id""".stripMargin,
      tables,
    ) shouldBe List.empty[Vector[Cell]]
  }

  "a scalar between bound" should "use the one value on each side" in {
    rows(
      """select id,
        |case when id between (select min(n) from u) and (select max(n) from u)
        |then 1 else 0 end as hit
        |from t order by id""".stripMargin,
      tables,
    ) shouldBe List(
      Vector(Cell.Int32(2), Cell.Int32(1)),
      Vector(Cell.Int32(4), Cell.Int32(1)),
      Vector(Cell.Null, Cell.Int32(0)),
    )
  }

  "two scalar rows" should "fail the query" in {
    refused("select (select n from u) as n from t", "more than one row", tables)
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("id", Array(2, 0, 4), Array(true, false, true)),
        ),
        2,
      ),
      "u" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("n", Array(2, 4))),
        2,
      ),
    )

  private def rows(
      sql: String,
      input: Map[String, Dataset[Row]],
  ): List[Vector[Cell]] =
    val columnar = listed(sql, input, columnar = true)
    val plain = listed(sql, input, columnar = false)
    columnar shouldBe plain
    columnar

  private def listed(
      sql: String,
      input: Map[String, Dataset[Row]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, input) match
      case QueryResult.Rows(found) =>
        val shape = PhysicalPlanner.lower(found.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        found.collect().toList.map(_.cells)
      case QueryResult.Value(Some(_), _) => fail(s"expected rows: $sql")
      case QueryResult.Value(None, _) => fail("expected a scalar value")
