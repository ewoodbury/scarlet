package com.ewoodbury.scarlet.sql

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * A classic group computes only the aggregates the select asks for. A HAVING clause that reads an
 * unselected aggregate keeps the full bundle.
 */
class TestSqlGroupRequestedMeasures extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = EngineConfig.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultPartitions = 2,
    spillEnabled = false,
    optimize = true,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(base)

  override def afterEach(): Unit =
    EngineConfig.set(original)
    ()

  private def grouped: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1, 1, 2)), WideInput.ints("n", Array(1, 2, 3))),
      2,
    )

  private def cells(sql: String): List[Vector[Cell]] =
    Sql.run(sql, Map("g" -> grouped)) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case QueryResult.Value(_, _) => fail(s"expected rows: $sql")

  "a classic group" should "return a lone sum" in {
    cells("select k, sum(n) as s from g group by k order by k") shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(3L)),
      Vector(Cell.Int32(2), Cell.Int64(3L)),
    )
  }

  it should "return a lone min" in {
    cells("select k, min(n) as m from g group by k order by k") shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(1)),
      Vector(Cell.Int32(2), Cell.Int32(3)),
    )
  }

  it should "return count(*) with no sum, min, or max" in {
    cells("select k, count(*) as c from g group by k order by k") shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(2L)),
      Vector(Cell.Int32(2), Cell.Int64(1L)),
    )
  }

  it should "return sum, min, and max together" in {
    cells("select k, sum(n) as s, min(n) as m, max(n) as x from g group by k order by k") shouldBe
      List(
        Vector(Cell.Int32(1), Cell.Int64(3L), Cell.Int32(1), Cell.Int32(2)),
        Vector(Cell.Int32(2), Cell.Int64(3L), Cell.Int32(3), Cell.Int32(3)),
      )
  }

  it should "keep the bundle when HAVING reads an unselected min" in {
    cells("select k, sum(n) as s from g group by k having min(n) > 1 order by k") shouldBe List(
      Vector(Cell.Int32(2), Cell.Int64(3L)),
    )
  }
