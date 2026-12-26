package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Two where-clause equalities link partsupp. The earlier one is the supplier key. The part key
 * belongs to the filtered part, so that equality is the join and the supplier equality stays a
 * filter.
 */
class TestSqlJoinKey extends AnyFlatSpec with Matchers with SqlBatch:

  "two comma equalities" should "join the filtered part key and keep the supplier filter" in {
    val columnar = cells(columnar = true)
    val plain = cells(columnar = false)
    columnar shouldBe plain
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(4)),
      Vector(Cell.Int32(1), Cell.Int32(3), Cell.Int32(5)),
    )
  }

  "the partsupp join" should "build on the part key, not the earlier supplier key" in {
    EngineConfig.set(base.copy(optimize = false, columnarExecution = false))
    val explained = Sql.explain(sql, tables)
    val plan = explained.split("\npath:").head
    val lines = plan.linesIterator.toVector
    val keys = lines.zipWithIndex.collect {
      case (line, index) if line.trim == "JoinKey" =>
        lines.lift(index + 1).map(_.trim.toInt)
    }.flatten
    keys.takeRight(2) shouldBe List(0, 0)
  }

  private def cells(columnar: Boolean): List[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case QueryResult.Rows(result) => result.collect().toList.map(_.cells)
      case QueryResult.Value(Some(_), _) => fail("expected rows")

      case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def sql: String =
    """select p_partkey, l_qty, ps_cost
      |from part, line, supply
      |where ps_suppkey = l_suppkey
      |and ps_partkey = l_partkey
      |and p_partkey = l_partkey
      |and p_name = 'green'
      |order by l_qty, ps_cost""".stripMargin

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "part" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("p_partkey", Array(1, 2)),
          WideInput.strings("p_name", Array("green", "red")),
        ),
        1,
      ),
      "line" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("l_partkey", Array(1, 1, 2)),
          WideInput.ints("l_suppkey", Array(10, 11, 10)),
          WideInput.ints("l_qty", Array(2, 3, 9)),
        ),
        1,
      ),
      "supply" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("ps_partkey", Array(1, 1, 9)),
          WideInput.ints("ps_suppkey", Array(10, 11, 10)),
          WideInput.ints("ps_cost", Array(4, 5, 7)),
        ),
        1,
      ),
    )
