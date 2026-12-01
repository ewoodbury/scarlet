package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}
import com.ewoodbury.scarlet.support.Check

/**
 * A fractional token is a scaled long. An integer literal stays an integer. An exponent and a 19th
 * digit are refused. A decimal quotient rounds half away from zero. A decimal average divides the sum by the
 * present count at that quotient scale and is null when nothing was present. A decimal min or max
 * keeps the source precision and scale and is null when nothing was present. The two paths agree.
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

  "a decimal product" should "store eighteen digits when the precisions sum past 18" in {
    val sql = "select price * cut as product from t"
    val (columnar, plain, shape) = both(sql, priced())
    shape should not be "none"
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(Vector(Cell.Decimal(18, 4, 600L)))
  }

  it should "promote an int factor" in {
    val sql = "select price * qty as product from t"
    val (columnar, plain, shape) = both(sql, priced())
    shape should not be "none"
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(Vector(Cell.Decimal(18, 2, 400L)))
  }

  "a decimal sum" should "skip nulls and stay null when nothing was present" in {
    val sql = "select sum(price) as total from t"
    val (columnar, plain, shape) = both(sql, nullablePrices())
    shape should not be "none"
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(Vector(Cell.Decimal(18, 2, 400L)))
    val empty = both(sql, emptyPrices())
    empty._1.map(_.cells) shouldBe empty._2.map(_.cells)
    empty._1.map(_.cells) shouldBe List(Vector(Cell.Null))
    val absent = both(sql, absentPrices())
    absent._1.map(_.cells) shouldBe List(Vector(Cell.Null))
  }

  it should "sum each group at the source scale" in {
    val sql = "select id, sum(price) as total from t group by id order by id"
    val (columnar, plain, shape) = both(sql, groupedPrices())
    shape should not be "none"
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(
      Vector(Cell.Int32(1), Cell.Decimal(18, 2, 200L)),
      Vector(Cell.Int32(2), Cell.Null),
    )
  }

  it should "refuse a total that needs a 19th digit" in {
    val tables = Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.decimals("price", 18, 0, Array(600000000000000000L, 600000000000000000L)),
        ),
        2,
      ),
    )
    val columnar = the[IllegalArgumentException] thrownBy runSum(tables, columnar = true)
    val plain = the[IllegalArgumentException] thrownBy runSum(tables, columnar = false)
    columnar.getMessage shouldBe "decimal value does not fit precision 18"
    plain.getMessage shouldBe "decimal value does not fit precision 18"
  }

  "a decimal min" should "skip nulls and stay null when nothing was present" in {
    val sql = "select min(price) as least, max(price) as most from t"
    val (columnar, plain, shape) = both(sql, nullablePrices())
    shape should not be "none"
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(
      Vector(Cell.Decimal(15, 2, 150L), Cell.Decimal(15, 2, 250L)),
    )
    val empty = both(sql, emptyPrices())
    empty._1.map(_.cells) shouldBe empty._2.map(_.cells)
    empty._1.map(_.cells) shouldBe List(Vector(Cell.Null, Cell.Null))
    val absent = both(sql, absentPrices())
    absent._1.map(_.cells) shouldBe absent._2.map(_.cells)
    absent._1.map(_.cells) shouldBe List(Vector(Cell.Null, Cell.Null))
  }

  it should "take the extreme of each group at the source scale" in {
    val sql =
      "select id, min(price) as least, max(price) as most from t group by id order by id"
    val (columnar, plain, shape) = both(sql, groupedPrices())
    shape should not be "none"
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(
      Vector(Cell.Int32(1), Cell.Decimal(15, 2, 50L), Cell.Decimal(15, 2, 150L)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null),
    )
  }

  it should "compare a negative unscaled value as the least" in {
    val tables = Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.decimals("price", 4, 2, Array(-250L, 0L, 150L)),
        ),
        2,
      ),
    )
    val sql = "select min(price) as least, max(price) as most from t"
    val (columnar, plain, shape) = both(sql, tables)
    shape should not be "none"
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(
      Vector(Cell.Decimal(4, 2, -250L), Cell.Decimal(4, 2, 150L)),
    )
  }

  it should "keep each outer row at the inner minimum, not the sum" in {
    val tables = Map(
      "offer" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("part", Array(1, 1, 2)),
          WideInput.decimals("cost", 4, 2, Array(150L, 50L, 80L)),
        ),
        2,
      ),
      "supply" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("part", Array(1, 1, 2)),
          WideInput.decimals("cost", 4, 2, Array(150L, 50L, 80L)),
        ),
        2,
      ),
    )
    val sql =
      """select offer.part, offer.cost
        |from offer
        |where offer.cost = (
        |  select min(supply.cost) from supply where supply.part = offer.part
        |)
        |order by offer.part, offer.cost""".stripMargin
    def read(columnar: Boolean): List[WideRow] =
      ScarletConf.set(base.copy(columnarExecution = columnar))
      Sql.run(sql, tables) match
        case SqlResult.Rows(rows) =>
          if columnar then
            val text = Check.text(rows.plan)
            text should include("Min(1)")
            text should not include ("Sum(")
          rows.collect().toList
        case SqlResult.Value(_, _) => fail(s"expected rows: $sql")
    val columnar = read(true)
    val plain = read(false)
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(
      Vector(Cell.Int32(1), Cell.Decimal(4, 2, 50L)),
      Vector(Cell.Int32(2), Cell.Decimal(4, 2, 80L)),
    )
  }

  "a decimal distinct" should "skip nulls and stay zero when nothing was present" in {
    val sql = "select count(distinct price) as n from t"
    val (columnar, plain, shape) = both(sql, nullablePrices())
    shape should not be "none"
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(Vector(Cell.Int64(2L)))
    val empty = both(sql, emptyPrices())
    empty._1.map(_.cells) shouldBe empty._2.map(_.cells)
    empty._1.map(_.cells) shouldBe List(Vector(Cell.Int64(0L)))
    val absent = both(sql, absentPrices())
    absent._1.map(_.cells) shouldBe absent._2.map(_.cells)
    absent._1.map(_.cells) shouldBe List(Vector(Cell.Int64(0L)))
  }

  "a decimal group key" should "count each present price once" in {
    val sql = "select price, count(*) as n from t group by price"
    val tables = Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.nullableDecimals(
            "price",
            4,
            2,
            Array(150L, 50L, 150L, 0L),
            Array(true, true, true, false),
          ),
        ),
        2,
      ),
    )
    val (columnar, plain, shape) = both(sql, tables)
    shape should not be "none"
    def ordered(rows: List[WideRow]): List[Vector[Cell]] =
      rows.map(_.cells).sortBy {
        case Vector(Cell.Decimal(_, _, value), _) => value
        case other => throw new IllegalArgumentException(s"grouped row $other")
      }
    ordered(columnar) shouldBe ordered(plain)
    ordered(columnar) shouldBe List(
      Vector(Cell.Decimal(4, 2, 50L), Cell.Int64(1L)),
      Vector(Cell.Decimal(4, 2, 150L), Cell.Int64(2L)),
    )
  }

  "a decimal join key" should "keep matching prices on both paths" in {
    val tables = Map(
      "offer" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("part", Array(1, 2, 3)),
          WideInput.decimals("cost", 4, 2, Array(150L, 50L, 80L)),
        ),
        2,
      ),
      "supply" -> DistCollection.ofColumns(
        Vector(
          WideInput.decimals("cost", 4, 2, Array(50L, 150L)),
          WideInput.ints("qty", Array(8, 9)),
        ),
        2,
      ),
    )
    val sql =
      """select offer.part, offer.cost, supply.qty
        |from offer join supply on offer.cost = supply.cost""".stripMargin
    val (columnar, plain, shape) = both(sql, tables)
    shape should not be "none"
    def ordered(rows: List[WideRow]): List[Vector[Cell]] =
      rows.map(_.cells).sortBy {
        case Vector(Cell.Int32(part), _, _) => part
        case other => throw new IllegalArgumentException(s"joined row $other")
      }
    ordered(columnar) shouldBe ordered(plain)
    ordered(columnar) shouldBe List(
      Vector(Cell.Int32(1), Cell.Decimal(4, 2, 150L), Cell.Int32(9)),
      Vector(Cell.Int32(2), Cell.Decimal(4, 2, 50L), Cell.Int32(8)),
    )
  }

  "a decimal average" should "divide the decimal sum by the present count" in {
    val sql = "select avg(price) as average from t"
    val (columnar, plain, shape) = both(sql, nullablePrices())
    shape should not be "none"
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(Vector(Cell.Decimal(18, 4, 20000L)))
  }

  it should "stay null when nothing was present" in {
    val empty = both("select avg(price) as average from t", emptyPrices())
    empty._3 should not be "none"
    empty._1.map(_.cells) shouldBe empty._2.map(_.cells)
    empty._1.map(_.cells) shouldBe List(Vector(Cell.Null))
    val absent = both("select avg(price) as average from t", absentPrices())
    absent._3 should not be "none"
    absent._1.map(_.cells) shouldBe absent._2.map(_.cells)
    absent._1.map(_.cells) shouldBe List(Vector(Cell.Null))
  }

  it should "average each group at the quotient scale" in {
    val sql = "select id, avg(price) as average from t group by id"
    val (columnar, plain, shape) = both(sql, groupedPrices())
    shape should not be "none"
    def ordered(rows: List[WideRow]): List[Vector[Cell]] =
      rows.map(_.cells).sortBy {
        case Vector(Cell.Int32(id), _) => id
        case other => throw new IllegalArgumentException(s"grouped average $other")
      }
    ordered(columnar) shouldBe ordered(plain)
    ordered(columnar) shouldBe List(
      Vector(Cell.Int32(1), Cell.Decimal(18, 4, 10000L)),
      Vector(Cell.Int32(2), Cell.Null),
    )
  }

  "a decimal quotient" should "round half away from zero" in {
    val sql = "select price / cut as q from t"
    val (columnar, plain, shape) = both(sql, priced())
    shape should not be "none"
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(Vector(Cell.Decimal(18, 4, 166667L)))
  }

  it should "keep a null dividend and refuse a present zero" in {
    val mixed = Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.nullableDecimals("price", 15, 2, Array(100L, 0L), Array(true, false)),
          WideInput.decimals("cut", 12, 2, Array(400L, 400L)),
        ),
        2,
      ),
    )
    val (columnar, plain, shape) = both("select price / cut as q from t", mixed)
    shape should not be "none"
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(
      Vector(Cell.Decimal(18, 4, 2500L)),
      Vector(Cell.Null),
    )
    val zero = Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.decimals("price", 15, 2, Array(100L)),
          WideInput.decimals("cut", 12, 2, Array(0L)),
        ),
        2,
      ),
    )
    val rowThrown = the[IllegalArgumentException] thrownBy runQuotient(zero, columnar = false)
    val batchThrown = the[IllegalArgumentException] thrownBy runQuotient(zero, columnar = true)
    rowThrown.getMessage shouldBe "divide by zero"
    batchThrown.getMessage shouldBe "divide by zero"
  }

  it should "leave a sum divided by a sum as a float" in {
    val sql = "select qty, sum(price) / sum(cut) as share from t group by qty"
    val (columnar, plain, shape) = both(sql, priced())
    shape should not be "none"
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    val share = java.math.BigDecimal.valueOf(100L, 2).doubleValue() /
      java.math.BigDecimal.valueOf(6L, 2).doubleValue()
    columnar.map(_.cells) shouldBe List(Vector(Cell.Int32(4), Cell.Float64(share)))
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

  private def runSum(
      tables: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): Unit =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run("select sum(price) from t", tables) match
      case SqlResult.Rows(rows) =>
        val _ = rows.collect()
      case SqlResult.Value(_, _) => fail("expected rows")

  private def runQuotient(
      tables: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): Unit =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run("select price / cut from t", tables) match
      case SqlResult.Rows(rows) =>
        val _ = rows.collect()
      case SqlResult.Value(_, _) => fail("expected rows")

  private def priced(): Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.decimals("price", 15, 2, Array(100L)),
          WideInput.decimals("cut", 12, 2, Array(6L)),
          WideInput.ints("qty", Array(4)),
        ),
        2,
      ),
    )

  private def nullablePrices(): Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.nullableDecimals(
            "price",
            15,
            2,
            Array(150L, 0L, 250L),
            Array(true, false, true),
          ),
        ),
        2,
      ),
    )

  private def emptyPrices(): Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(WideInput.decimals("price", 15, 2, Array.emptyLongArray)),
        2,
      ),
    )

  private def absentPrices(): Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.nullableDecimals("price", 15, 2, Array(0L), Array(false)),
        ),
        2,
      ),
    )

  private def groupedPrices(): Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 1, 2)),
          WideInput.nullableDecimals(
            "price",
            15,
            2,
            Array(150L, 50L, 0L),
            Array(true, true, false),
          ),
        ),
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
