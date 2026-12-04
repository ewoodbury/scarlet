package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * SQL IS NULL and IS NOT NULL are a boolean compute that is never unknown. Results match optimize
 * off, the row path, and a small DuckDB oracle. A comparison with a missing value stays unknown;
 * IS NULL of that value is true.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlIsNull extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "is null" should "flag a missing value and keep a present one false" in {
    val sql = "select k, q, q is null as missing from nums order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Bool(false)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Bool(true)),
      Vector(Cell.Int32(3), Cell.Int32(4), Cell.Bool(false)),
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

  "is not null" should "keep only present values" in {
    val sql = "select k, q from nums where q is not null order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10)),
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

  "where is null" should "keep only missing values" in {
    val sql = "select k from nums where q is null order by k"
    val expected = List(Vector(Cell.Int32(2)))
    val (columnar, _) = rows(sql, nums, optimize = true)
    val (plain, _) = rows(sql, nums, optimize = false)
    val (rowPath, _) = rows(sql, nums, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nums, Set.empty)) shouldBe true
  }

  "a searched case" should "take the else arm when the value is present" in {
    val sql =
      "select k, case when q is null then 0 else q end as filled from nums order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Int32(0)),
      Vector(Cell.Int32(3), Cell.Int32(4)),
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

  "is null of an expression" should "be true when an input is missing" in {
    val sql = "select k, (q + 1) is null as missing from nums order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(false)),
      Vector(Cell.Int32(2), Cell.Bool(true)),
      Vector(Cell.Int32(3), Cell.Bool(false)),
    )
    val (columnar, _) = rows(sql, nums, optimize = true)
    val (plain, _) = rows(sql, nums, optimize = false)
    val (rowPath, _) = rows(sql, nums, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nums, Set.empty)) shouldBe true
  }

  "not is null" should "agree with is not null" in {
    val sql = "select k from nums where not q is null order by k"
    val expected = List(Vector(Cell.Int32(1)), Vector(Cell.Int32(3)))
    val (columnar, _) = rows(sql, nums, optimize = true)
    val (plain, _) = rows(sql, nums, optimize = false)
    val (rowPath, _) = rows(sql, nums, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nums, Set.empty)) shouldBe true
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
