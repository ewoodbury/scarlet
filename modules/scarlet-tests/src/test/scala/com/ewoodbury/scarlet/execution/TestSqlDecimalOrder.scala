package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * Decimal ORDER BY, including three or more keys, and a correlated decimal min-join lower onto
 * ColumnStage. Results match the flag-off optimizer, the row path, and a small DuckDB oracle.
 * Official pins are not changed.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlDecimalOrder extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultShufflePartitions = 2,
    spillEnabled = false,
    sqlRel = true,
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
    val (columnar, shape) = rows(sql, items, optimize = true)
    val (plain, _) = rows(sql, items, optimize = false)
    val (rowPath, _) = rows(sql, items, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, items, Set.empty)) shouldBe true
    shape shouldBe "WideSort(Scan)"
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
    val (columnar, shape) = rows(sql, ranked, optimize = true)
    val (plain, _) = rows(sql, ranked, optimize = false)
    val (rowPath, _) = rows(sql, ranked, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, ranked, Set.empty)) shouldBe true
    shape shouldBe "WideSort(Scan)"
  }

  "a four-key decimal order" should "use the fourth key when the third does not split the tie" in {
    val sql = "select id, k, price from ranked order by price desc, k, price, id"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("a"), Cell.Decimal(4, 2, 100L)),
      Vector(Cell.Int32(4), Cell.Utf8("a"), Cell.Decimal(4, 2, 100L)),
      Vector(Cell.Int32(3), Cell.Utf8("b"), Cell.Decimal(4, 2, 100L)),
      Vector(Cell.Int32(2), Cell.Utf8("a"), Cell.Decimal(4, 2, 50L)),
    )
    val (columnar, shape) = rows(sql, ranked, optimize = true)
    val (plain, _) = rows(sql, ranked, optimize = false)
    val (rowPath, _) = rows(sql, ranked, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, ranked, Set.empty)) shouldBe true
    shape shouldBe "WideSort(Scan)"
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
    val (columnar, shape) = rows(sql, supply, optimize = true)
    val (plain, _) = rows(sql, supply, optimize = false)
    val (rowPath, _) = rows(sql, supply, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, supply, Set.empty)) shouldBe true
    shape should include("WideSort")
    shape should include("WideHashJoin")
    shape should include("WideGroup")
  }

  private def rows(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      optimize: Boolean,
      columnar: Boolean = true,
  ): (List[Vector[Cell]], String) =
    ScarletConf.set(base.copy(optimize = optimize, columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(result) =>
        val lowered = ColumnarPlanner.lower(result.plan).map(_.shape).getOrElse("none")
        (result.collect().toList.map(_.cells), lowered)
      case SqlResult.Value(_, _) => fail("expected rows")

  private def sameRows(left: List[Vector[Cell]], right: List[Vector[Cell]]): Boolean =
    left.sizeCompare(right) == 0 && left.zip(right).forall((a, b) => sameRow(a, b))

  private def sameRow(left: Vector[Cell], right: Vector[Cell]): Boolean =
    left.sizeCompare(right) == 0 && left.zip(right).forall((a, b) => sameCell(a, b))

  private def sameCell(left: Cell, right: Cell): Boolean = (left, right) match
    case (Cell.Null, Cell.Null) => true
    case (Cell.Utf8(a), Cell.Utf8(b)) => a == b
    case _ =>
      (numeric(left), numeric(right)) match
        case (Some(a), Some(b)) => a.compareTo(b) == 0
        case _ => left == right

  private def numeric(cell: Cell): Option[java.math.BigDecimal] = cell match
    case Cell.Int32(value) => Some(java.math.BigDecimal.valueOf(value.toLong))
    case Cell.Int64(value) => Some(java.math.BigDecimal.valueOf(value))
    case Cell.Decimal(_, scale, unscaled) => Some(java.math.BigDecimal.valueOf(unscaled, scale))
    case _ => None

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
