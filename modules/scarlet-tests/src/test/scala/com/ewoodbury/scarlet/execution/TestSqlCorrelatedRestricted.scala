package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Correlated aggregates whose inner scan is restricted to the outer keys. A part with no inner
 * rows, a null measure, and duplicate keys must behave exactly as the unrestricted aggregate.
 */
class TestSqlCorrelatedRestricted extends AnyFlatSpec with Matchers with SqlBatch:

  private val tables: Map[String, Dataset[Row]] = Map(
    "part" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4)),
        WideInput.strings("brand", Array("A", "A", "B", "A")),
      ),
      1,
    ),
    "lineitem" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("part", Array(1, 1, 1, 2, 3, 1)),
        WideInput.nullableInts(
          "qty",
          Array(4, 0, 30, 100, 1, 20),
          Array(true, false, true, true, true, true),
        ),
      ),
      1,
    ),
  )

  private def run(sql: String): List[Vector[Cell]] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) => rows.collect().toVector.map(_.cells).toList
      case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")

      case QueryResult.Value(None, _) => fail("expected a scalar value")
  "a restricted correlated average" should "match only rows below half the part average" in {
    run(
      """select l.part, l.qty from lineitem l, part p
        |where p.id = l.part and p.brand = 'A'
        |and l.qty < (select 0.5 * avg(qty) from lineitem where part = p.id)
        |order by l.part, l.qty""".stripMargin,
    ) shouldBe List(Vector(Cell.Int32(1), Cell.Int32(4)))
  }

  it should "drop a part with no inner rows when the outer side is the part table" in {
    run(
      """select p.id from part p
        |where p.id < (select avg(qty) from lineitem where part = p.id and qty > 25)
        |order by p.id""".stripMargin,
    ) shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
  }

  "a restricted correlated sum" should "compare against the summed part quantity" in {
    run(
      """select l.part, l.qty from lineitem l, part p
        |where p.id = l.part and p.brand = 'A'
        |and l.qty < (select sum(qty) from lineitem where part = p.id)
        |order by l.part, l.qty""".stripMargin,
    ) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(4)),
      Vector(Cell.Int32(1), Cell.Int32(20)),
      Vector(Cell.Int32(1), Cell.Int32(30)),
    )
  }

  "a restricted correlated min" should "keep only rows at the part minimum" in {
    run(
      """select l.part, l.qty from lineitem l, part p
        |where p.id = l.part and p.brand = 'A'
        |and l.qty = (select min(qty) from lineitem where part = p.id)
        |order by l.part, l.qty""".stripMargin,
    ) shouldBe List(Vector(Cell.Int32(1), Cell.Int32(4)), Vector(Cell.Int32(2), Cell.Int32(100)))
  }

  "a restricted correlated max" should "keep only rows at the part maximum" in {
    run(
      """select l.part, l.qty from lineitem l, part p
        |where p.id = l.part and p.brand = 'A'
        |and l.qty = (select max(qty) from lineitem where part = p.id)
        |order by l.part, l.qty""".stripMargin,
    ) shouldBe List(Vector(Cell.Int32(1), Cell.Int32(30)), Vector(Cell.Int32(2), Cell.Int32(100)))
  }
