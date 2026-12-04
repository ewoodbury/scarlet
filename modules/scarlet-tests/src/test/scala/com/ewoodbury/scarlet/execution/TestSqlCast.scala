package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * SQL CAST of a column or expression reuses ColumnExpr.Cast. Results match optimize off, the row
 * path, and a small DuckDB oracle. CAST to an unsized varchar runs for int, long, bool, and
 * string; float, decimal, a sized varchar, or a conversion that would disagree with DuckDB names
 * the node.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlCast extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "cast to bigint" should "widen an int column and keep a null" in {
    val sql = "select k, q, cast(q as bigint) as wide from nums order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(10)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Int32(4), Cell.Int64(4)),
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

  "a postgres-style cast" should "widen the same way" in {
    val sql = "select k, q::bigint as wide from nums order by k"
    val (columnar, shape) = rows(sql, nums, optimize = true)
    val (plain, _) = rows(sql, nums, optimize = false)
    val (rowPath, _) = rows(sql, nums, optimize = true, columnar = false)
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(10)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Int64(4)),
    )
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nums, Set.empty)) shouldBe true
    shape should include("WideCompute")
  }

  "cast to double" should "turn an int into a float64" in {
    val sql = "select k, cast(k as double) as d from nums order by k"
    val (columnar, shape) = rows(sql, nums, optimize = true)
    val (plain, _) = rows(sql, nums, optimize = false)
    val (rowPath, _) = rows(sql, nums, optimize = true, columnar = false)
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Float64(1.0)),
      Vector(Cell.Int32(2), Cell.Float64(2.0)),
      Vector(Cell.Int32(3), Cell.Float64(3.0)),
    )
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nums, Set.empty)) shouldBe true
    shape should include("WideCompute")
  }

  "cast to decimal" should "scale an int onto decimal(10, 2)" in {
    val sql = "select k, cast(k as decimal(10, 2)) as price from nums order by k"
    val (columnar, shape) = rows(sql, nums, optimize = true)
    val (plain, _) = rows(sql, nums, optimize = false)
    val (rowPath, _) = rows(sql, nums, optimize = true, columnar = false)
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Decimal(10, 2, 100L)),
      Vector(Cell.Int32(2), Cell.Decimal(10, 2, 200L)),
      Vector(Cell.Int32(3), Cell.Decimal(10, 2, 300L)),
    )
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nums, Set.empty)) shouldBe true
    shape should include("WideCompute")
  }

  "cast of a decimal" should "lower onto double" in {
    val sql = "select k, price, cast(price as double) as d from prices order by k"
    val (columnar, shape) = rows(sql, prices, optimize = true)
    val (plain, _) = rows(sql, prices, optimize = false)
    val (rowPath, _) = rows(sql, prices, optimize = true, columnar = false)
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Decimal(12, 2, 150L), Cell.Float64(1.5)),
      Vector(Cell.Int32(2), Cell.Decimal(12, 2, 250L), Cell.Float64(2.5)),
      Vector(Cell.Int32(3), Cell.Decimal(12, 2, 200L), Cell.Float64(2.0)),
    )
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, prices, Set.empty)) shouldBe true
    shape should include("WideCompute")
  }

  "a date literal cast" should "still fold to a day count" in {
    val sql = "select k, cast('2020-01-02' as date) as day from nums order by k"
    val (columnar, _) = rows(sql, nums, optimize = true)
    val (plain, _) = rows(sql, nums, optimize = false)
    val (rowPath, _) = rows(sql, nums, optimize = true, columnar = false)
    columnar shouldBe plain
    columnar shouldBe rowPath
    val days = columnar.flatMap(_.lift(1)).distinct
    days.size shouldBe 1
    days.headOption match
      case Some(_: Cell.Int32) => succeed
      case other => fail(s"expected an Int32 date, got $other")
  }

  "cast to varchar" should "print an int and keep a null" in {
    val sql = "select k, cast(q as varchar) as t, cast(k as text) as u from nums order by k"
    val (columnar, shape) = rows(sql, nums, optimize = true)
    val (plain, _) = rows(sql, nums, optimize = false)
    val (rowPath, _) = rows(sql, nums, optimize = true, columnar = false)
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Utf8("10"), Cell.Utf8("1")),
      Vector(Cell.Int32(2), Cell.Null, Cell.Utf8("2")),
      Vector(Cell.Int32(3), Cell.Utf8("4"), Cell.Utf8("3")),
    )
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nums, Set.empty)) shouldBe true
    shape should include("WideCompute")
  }

  it should "print a negative bigint, a bool, and keep a string" in {
    val sql =
      "select k, cast(n as varchar) as a, cast(b as varchar) as c, cast(w as varchar) as d " +
        "from mixed order by k"
    val (columnar, _) = rows(sql, mixed, optimize = true)
    val (plain, _) = rows(sql, mixed, optimize = false)
    val (rowPath, _) = rows(sql, mixed, optimize = true, columnar = false)
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Utf8("-1"), Cell.Utf8("true"), Cell.Utf8("hi")),
      Vector(Cell.Int32(2), Cell.Utf8("9000000000"), Cell.Utf8("false"), Cell.Utf8("")),
    )
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, mixed, Set.empty)) shouldBe true
  }

  it should "bind a null and a string literal" in {
    val sql =
      "select k, cast(null as varchar) as n, cast('hello' as varchar) as h, 7::varchar as s " +
        "from nums order by k"
    val (columnar, _) = rows(sql, nums, optimize = true)
    val (plain, _) = rows(sql, nums, optimize = false)
    columnar shouldBe List(1, 2, 3).map(k =>
      Vector(Cell.Int32(k), Cell.Null, Cell.Utf8("hello"), Cell.Utf8("7")),
    )
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, nums, Set.empty)) shouldBe true
  }

  it should "name the node for a float, a decimal, or a sized varchar" in {
    List(
      "select cast(price as varchar) from prices" -> prices,
      "select cast(cast(k as double) as varchar) from nums" -> nums,
      "select cast(k as varchar(3)) from nums" -> nums,
    ).foreach { (sql, input) =>
      val thrown = the[IllegalArgumentException] thrownBy {
        val _ = Sql.run(sql, input)
      }
      thrown.getMessage should include("CastExpression")
    }
  }

  "cast of a decimal to an integer" should "name the node" in {
    val asInt = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select cast(price as int) from prices", prices)
    }
    val asBigint = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select cast(price as bigint) from prices", prices)
    }
    asInt.getMessage should include("CastExpression")
    asBigint.getMessage should include("CastExpression")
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

  private def mixed: Map[String, DistCollection[WideRow]] =
    Map(
      "mixed" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2)),
          WideInput.longs("n", Array(-1L, 9000000000L)),
          WideInput.bools("b", Array(true, false)),
          WideInput.strings("w", Array("hi", "")),
        ),
        1,
      ),
    )

  private def prices: Map[String, DistCollection[WideRow]] =
    Map(
      "prices" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3)),
          WideInput.decimals("price", 12, 2, Array(150L, 250L, 200L)),
        ),
        1,
      ),
    )
