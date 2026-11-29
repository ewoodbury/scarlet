package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/** TPC-H 8 divides one sum by another. The share is a float. */
class TestSqlRatio extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultShufflePartitions = 2,
    spillEnabled = false,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(base)

  override def afterEach(): Unit =
    ScarletConf.set(original)
    ()

  "a ratio of two sums" should "be a float share" in {
    run(ratio, shares) shouldBe List(
      Vector(Cell.Int32(1), Cell.Float64(0.75)),
    )
  }

  "a case in the numerator" should "keep the matching volume" in {
    run(market, nations) shouldBe List(
      Vector(Cell.Int32(1995), Cell.Float64(0.75)),
      Vector(Cell.Int32(1996), Cell.Float64(0.5)),
    )
  }

  "a sum of two sums" should "stay refused" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = cells(added, shares, columnar = false)
    }
    failed.getMessage should include("grouped select")
  }

  private def run(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
  ): List[Vector[Cell]] =
    val columnar = cells(sql, tables, columnar = true)
    val plain = cells(sql, tables, columnar = false)
    columnar shouldBe plain
    columnar

  private def cells(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(result) => result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")

  private def ratio: String =
    """select id, sum(part) / sum(whole) as mkt_share
      |from sale
      |group by id""".stripMargin

  private def added: String =
    """select id, sum(part) + sum(whole) as total
      |from sale
      |group by id""".stripMargin

  private def market: String =
    """select o_year,
      |sum(case when nation = 'BRAZIL' then volume else 0 end) / sum(volume) as mkt_share
      |from sale
      |group by o_year
      |order by o_year""".stripMargin

  private def shares: Map[String, DistCollection[WideRow]] =
    Map(
      "sale" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 1)),
          WideInput.ints("part", Array(1, 2)),
          WideInput.ints("whole", Array(2, 2)),
        ),
        1,
      ),
    )

  private def nations: Map[String, DistCollection[WideRow]] =
    Map(
      "sale" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("o_year", Array(1995, 1995, 1996, 1996)),
          WideInput.strings("nation", Array("BRAZIL", "FRANCE", "BRAZIL", "FRANCE")),
          WideInput.ints("volume", Array(3, 1, 1, 1)),
        ),
        1,
      ),
    )
