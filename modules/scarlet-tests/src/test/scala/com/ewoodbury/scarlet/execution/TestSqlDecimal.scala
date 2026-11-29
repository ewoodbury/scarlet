package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * A fractional token is a scaled long. An integer literal stays an integer. An exponent and a 19th
 * digit are refused. The two paths agree.
 */
class TestSqlDecimal extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "a fractional literal" should "keep the token's scale" in {
    val sql =
      """select 0.06 as a, 0.01 as b, 0.00 as c, 0.5 as d, 0.2 as e, 7.0 as f,
        |100.00 as g, 0.0001 as h, -0.06 as neg, +0.06 as pos, 1 as whole
        |from t""".stripMargin
    val (columnar, plain, shape) = both(sql, one())
    shape should not be "none"
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    val cells = columnar.lift(0) match
      case Some(row) => row.cells
      case None => fail("expected one row")
    cells.lift(0) shouldBe Some(Cell.Decimal(2, 2, 6L))
    cells.lift(1) shouldBe Some(Cell.Decimal(2, 2, 1L))
    cells.lift(2) shouldBe Some(Cell.Decimal(2, 2, 0L))
    cells.lift(3) shouldBe Some(Cell.Decimal(1, 1, 5L))
    cells.lift(4) shouldBe Some(Cell.Decimal(1, 1, 2L))
    cells.lift(5) shouldBe Some(Cell.Decimal(2, 1, 70L))
    cells.lift(6) shouldBe Some(Cell.Decimal(5, 2, 10000L))
    cells.lift(7) shouldBe Some(Cell.Decimal(4, 4, 1L))
    cells.lift(8) shouldBe Some(Cell.Decimal(2, 2, -6L))
    cells.lift(9) shouldBe Some(Cell.Decimal(2, 2, 6L))
    cells.lift(10) shouldBe Some(Cell.Int32(1))
  }

  "a decimal compare" should "align a finer literal" in {
    val sql = "select id from t where price = 0.060 order by id"
    val (columnar, plain, shape) = both(sql, prices())
    shape should not be "none"
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(Vector(Cell.Int32(1)))
  }

  "an exponent" should "stay refused" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select 1.0e2 as v from t", one())
    }
    failed.getMessage should include("exponent")
  }

  "a 19-digit literal" should "stay refused" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select 1.234567890123456789 as v from t", one())
    }
    failed.getMessage should include("precision")
  }

  private def both(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
  ): (List[WideRow], List[WideRow], String) =
    def read(columnar: Boolean): (List[WideRow], String) =
      ScarletConf.set(base.copy(columnarExecution = columnar))
      Sql.run(sql, tables) match
        case SqlResult.Rows(rows) =>
          val shape = ColumnarPlanner.lower(rows.plan).map(_.shape).getOrElse("none")
          if columnar then shape should not be "none"
          (rows.collect().toList, shape)
        case SqlResult.Value(_, _) => fail(s"expected rows: $sql")
    val columnar = read(true)
    val plain = read(false)
    (columnar._1, plain._1, columnar._2)

  private def one(): Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1))),
        2,
      ),
    )

  private def prices(): Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2)),
          WideInput.decimals("price", 15, 2, Array(6L, 1L)),
        ),
        2,
      ),
    )
