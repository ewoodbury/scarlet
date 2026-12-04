package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * SQL COALESCE and NULLIF reuse IS NULL and the existing one-WHEN CASE. Results match optimize
 * off, the row path, and a small DuckDB oracle. A lone COALESCE argument still names the node.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlCoalesce extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "coalesce" should "fill a missing value and keep a present one" in {
    val sql = "select k, q, coalesce(q, 0) as filled from nums order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Int32(0)),
      Vector(Cell.Int32(3), Cell.Int32(4), Cell.Int32(4)),
    )
    val (columnar, shape) = rows(sql, nums, optimize = true)
    val (plain, _) = rows(sql, nums, optimize = false)
    val (rowPath, _) = rows(sql, nums, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nums, Set.empty)) shouldBe true
    shape should include("WideCompute")
  }

  "coalesce of three arguments" should "take the first present value" in {
    val sql = "select k, coalesce(q, k, 0) as filled from nums order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Int32(2)),
      Vector(Cell.Int32(3), Cell.Int32(4)),
    )
    val (columnar, _) = rows(sql, nums, optimize = true)
    val (plain, _) = rows(sql, nums, optimize = false)
    val (rowPath, _) = rows(sql, nums, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nums, Set.empty)) shouldBe true
  }

  "coalesce" should "skip a null literal" in {
    val sql = "select k, coalesce(null, q, 0) as filled from nums order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Int32(0)),
      Vector(Cell.Int32(3), Cell.Int32(4)),
    )
    val (columnar, _) = rows(sql, nums, optimize = true)
    val (plain, _) = rows(sql, nums, optimize = false)
    val (rowPath, _) = rows(sql, nums, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nums, Set.empty)) shouldBe true
  }

  "nullif" should "turn a matching value into null and keep the rest" in {
    val sql = "select k, q, nullif(q, 4) as skipped from nums order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Int32(4), Cell.Null),
    )
    val (columnar, shape) = rows(sql, nums, optimize = true)
    val (plain, _) = rows(sql, nums, optimize = false)
    val (rowPath, _) = rows(sql, nums, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nums, Set.empty)) shouldBe true
    shape should include("WideCompute")
  }

  "nullif of a null replacement" should "keep a present value" in {
    val sql = "select k, q, nullif(q, null) as kept from nums order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Int32(4), Cell.Int32(4)),
    )
    val (columnar, _) = rows(sql, nums, optimize = true)
    val (plain, _) = rows(sql, nums, optimize = false)
    val (rowPath, _) = rows(sql, nums, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nums, Set.empty)) shouldBe true
  }

  "a lone coalesce" should "name the node" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select coalesce(q) from nums", nums)
    }
    thrown.getMessage should include("Function")
  }

  private def rows(
      sql: String,
      input: Map[String, DistCollection[WideRow]],
      optimize: Boolean,
      columnar: Boolean = true,
  ): (List[Vector[Cell]], String) =
    ScarletConf.set(base.copy(optimize = optimize, columnarExecution = columnar))
    Sql.run(sql, input) match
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
    case Cell.Float64(value) => Some(java.math.BigDecimal.valueOf(value))
    case Cell.Float32(value) => Some(java.math.BigDecimal.valueOf(value.toDouble))
    case Cell.Decimal(_, scale, unscaled) => Some(java.math.BigDecimal.valueOf(unscaled, scale))
    case _ => None

  private def nums: Map[String, DistCollection[WideRow]] =
    Map(
      "nums" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3)),
          WideInput.nullableInts("q", Array(10, 0, 4), Array(true, false, true)),
        ),
        1,
      ),
    )
