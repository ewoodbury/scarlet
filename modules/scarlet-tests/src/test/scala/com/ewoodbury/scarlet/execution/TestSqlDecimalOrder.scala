package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * Decimal ORDER BY, including three or more keys, and a correlated decimal min-join lower onto
 * ColumnStage. Results match the flag-off optimizer, the row path, and a small DuckDB oracle.
 * Official pins are not changed.
 */
class TestSqlDecimalOrder extends AnyFlatSpec with BeforeAndAfterEach with SqlQueryCheck:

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

  "a decimal order" should "lower and keep the prices in order" in {
    val sql = "select id, price from items order by price, id"
    val expected = List(
      Vector(Cell.Int32(2), Cell.Decimal(4, 2, 50L)),
      Vector(Cell.Int32(1), Cell.Decimal(4, 2, 100L)),
      Vector(Cell.Int32(3), Cell.Decimal(4, 2, 100L)),
    )
    agreePaths(sql, expected, items) shouldBe "WideSort(Scan)"
  }

  "a descending decimal order" should "put the largest price first" in {
    val sql = "select id, price from items order by price desc, id"
    val (columnar, shape) = rows(sql, items, optimize = true)
    val (plain, _) = rows(sql, items, optimize = false)
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Decimal(4, 2, 100L)),
      Vector(Cell.Int32(3), Cell.Decimal(4, 2, 100L)),
      Vector(Cell.Int32(2), Cell.Decimal(4, 2, 50L)),
    )
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, items, Set.empty)) shouldBe true
    shape shouldBe "WideSort(Scan)"
  }

  "a three-key decimal order" should "break ties on the later keys and lower" in {
    val sql = "select id, k, price from ranked order by price, k, id desc"
    val expected = List(
      Vector(Cell.Int32(2), Cell.Utf8("a"), Cell.Decimal(4, 2, 50L)),
      Vector(Cell.Int32(4), Cell.Utf8("a"), Cell.Decimal(4, 2, 100L)),
      Vector(Cell.Int32(1), Cell.Utf8("a"), Cell.Decimal(4, 2, 100L)),
      Vector(Cell.Int32(3), Cell.Utf8("b"), Cell.Decimal(4, 2, 100L)),
    )
    agreePaths(sql, expected, ranked) shouldBe "WideSort(Scan)"
  }

  "a four-key decimal order" should "use the fourth key when the third does not split the tie" in {
    val sql = "select id, k, price from ranked order by price desc, k, price, id"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("a"), Cell.Decimal(4, 2, 100L)),
      Vector(Cell.Int32(4), Cell.Utf8("a"), Cell.Decimal(4, 2, 100L)),
      Vector(Cell.Int32(3), Cell.Utf8("b"), Cell.Decimal(4, 2, 100L)),
      Vector(Cell.Int32(2), Cell.Utf8("a"), Cell.Decimal(4, 2, 50L)),
    )
    agreePaths(sql, expected, ranked) shouldBe "WideSort(Scan)"
  }

  "a correlated decimal min" should "keep the matching cost and lower" in {
    val sql =
      """select supply.part, supply.cost
        |from supply
        |where supply.cost = (
        |  select min(offer.cost) from offer where offer.part = supply.part
        |)
        |order by supply.part""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Decimal(4, 2, 80L)),
      Vector(Cell.Int32(2), Cell.Decimal(4, 2, 50L)),
    )
    val shape = agreePaths(sql, expected, supply)
    shape should include("WideSort")
    shape should include("WideHashJoin")
    shape should include("WideGroup")
  }

  private def ranked: Map[String, DistCollection[WideRow]] =
    Map(
      "ranked" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3, 4)),
          WideInput.strings("k", Array("a", "a", "b", "a")),
          WideInput.decimals("price", 4, 2, Array(100L, 50L, 100L, 100L)),
        ),
        1,
      ),
    )

  private def items: Map[String, DistCollection[WideRow]] =
    Map(
      "items" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3)),
          WideInput.decimals("price", 4, 2, Array(100L, 50L, 100L)),
        ),
        1,
      ),
    )

  private def supply: Map[String, DistCollection[WideRow]] =
    Map(
      "supply" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("part", Array(1, 1, 2, 2)),
          WideInput.decimals("cost", 4, 2, Array(80L, 90L, 50L, 75L)),
        ),
        1,
      ),
      "offer" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("part", Array(1, 1, 2, 2)),
          WideInput.decimals("cost", 4, 2, Array(80L, 95L, 60L, 50L)),
        ),
        1,
      ),
    )
