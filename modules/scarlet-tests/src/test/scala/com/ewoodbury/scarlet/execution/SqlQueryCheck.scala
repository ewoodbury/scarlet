package com.ewoodbury.scarlet.execution

import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Shared check / path / rows / refused / sameRows helpers for SQL tests. Per-test tables, expected
 * rows, and DuckDB pins stay in each class; [[nums]] is the shared exception. [[refusedAtCollect]]
 * is for suites that observe a folded IllegalArgumentException at collect time.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
trait SqlQueryCheck extends Matchers:

  protected def nums: Map[String, Dataset[Row]] =
    Map(
      "nums" -> SqlTables.numsKq,
    )

  final def check(
      sql: String,
      expected: List[Vector[Cell]],
      input: Map[String, Dataset[Row]],
  ): Unit =
    agreePaths(sql, expected, input) should include("WideCompute")

  /** Runs the four path checks and returns the optimize-on shape. */
  final def agreePaths(
      sql: String,
      expected: List[Vector[Cell]],
      input: Map[String, Dataset[Row]],
  ): String =
    val (columnar, shape) = duckPaths(sql, input)
    columnar shouldBe expected
    shape

  /**
   * Optimize on, optimize off, and (unless rowPath is false) the row path agree. Returns the
   * optimize-on rows and shape.
   */
  final def samePaths(
      sql: String,
      input: Map[String, Dataset[Row]],
      rowPath: Boolean = true,
  ): (List[Vector[Cell]], String) =
    val (columnar, shape) = rows(sql, input, optimize = true)
    val (plain, _) = rows(sql, input, optimize = false)
    columnar shouldBe plain
    if rowPath then
      val (onRows, _) = rows(sql, input, optimize = true, columnar = false)
      columnar shouldBe onRows
    (columnar, shape)

  /**
   * Like [[agreePaths]] for results holding NaN or infinity: compares rows through [[sameRows]]
   * (which treats NaN equal to NaN and keeps infinity exact) instead of Scala equality, which
   * treats NaN as unequal to itself.
   */
  final def agreeSpecialPaths(
      sql: String,
      expected: List[Vector[Cell]],
      input: Map[String, Dataset[Row]],
  ): String =
    val (columnar, shape) = rows(sql, input, optimize = true)
    val (plain, _) = rows(sql, input, optimize = false)
    sameRows(columnar, plain) shouldBe true
    val (onRows, _) = rows(sql, input, optimize = true, columnar = false)
    sameRows(columnar, onRows) shouldBe true
    sameRows(columnar, expected) shouldBe true
    sameRows(columnar, DuckConformance.query(sql, input)) shouldBe true
    shape

  /** [[samePaths]] plus the DuckDB oracle; dates names the int columns DuckDB reads as dates. */
  final def duckPaths(
      sql: String,
      input: Map[String, Dataset[Row]],
      rowPath: Boolean = true,
      dates: Set[String] = Set.empty,
  ): (List[Vector[Cell]], String) =
    val (columnar, shape) = samePaths(sql, input, rowPath)
    sameRows(columnar, DuckConformance.query(sql, input, dates)) shouldBe true
    (columnar, shape)

  /** One value, or rows, that [[duckPaths]] would compare. */
  final def duckValue(sql: String, input: Map[String, Dataset[Row]]): Unit =
    Sql.run(sql, input) match
      case QueryResult.Value(Some(found), _) =>
        val one = List(Vector(Cell.Int64(found.toString.toLong)))
        sameRows(one, DuckConformance.query(sql, input)) shouldBe true
      case _ =>
        val _ = duckPaths(sql, input)

  final def rows(
      sql: String,
      input: Map[String, Dataset[Row]],
      optimize: Boolean,
      columnar: Boolean = true,
  ): (List[Vector[Cell]], String) =
    val saved = EngineConfig.get
    EngineConfig.set(EngineConfig.get.copy(optimize = optimize, columnarExecution = columnar))
    try
      Sql.run(sql, input) match
        case QueryResult.Rows(result) =>
          val lowered = PhysicalPlanner.lower(result.plan).map(_.shape).getOrElse("none")
          (result.collect().toList.map(_.cells), lowered)
        case QueryResult.Value(Some(_), _) => fail("expected rows")
        case QueryResult.Value(None, _) => fail("expected a scalar value")
    finally EngineConfig.set(saved)
  final def refused(
      sql: String,
      node: String,
      input: Map[String, Dataset[Row]],
  ): Unit =
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(sql, input)
    }
    thrown.getMessage should include(node)

  final def refusedAtCollect(
      sql: String,
      node: String,
      input: Map[String, Dataset[Row]],
  ): Unit =
    val thrown = the[IllegalArgumentException] thrownBy {
      Sql.run(sql, input) match
        case QueryResult.Rows(result) =>
          val _ = result.collect()
        case QueryResult.Value(Some(_), _) => fail("expected rows")
        case QueryResult.Value(None, _) => fail("expected a scalar value")
    }
    thrown.getMessage should include(node)

  final def sameRows(left: List[Vector[Cell]], right: List[Vector[Cell]]): Boolean =
    left.sizeCompare(right) == 0 && left.zip(right).forall((a, b) => sameRow(a, b))

  private def sameRow(left: Vector[Cell], right: Vector[Cell]): Boolean =
    left.sizeCompare(right) == 0 && left.zip(right).forall((a, b) => sameCell(a, b))

  private def sameCell(left: Cell, right: Cell): Boolean = (left, right) match
    case (Cell.Null, Cell.Null) => true
    case (Cell.Bool(a), Cell.Bool(b)) => a == b
    case (Cell.Int32(a), Cell.Int32(b)) => a == b
    case (Cell.Int64(a), Cell.Int64(b)) => a == b
    case (Cell.Utf8(a), Cell.Utf8(b)) => a == b
    case (Cell.Float64(a), Cell.Float64(b)) if specialFloat(a) || specialFloat(b) =>
      java.lang.Double.compare(a, b) == 0
    case (Cell.Float32(a), Cell.Float32(b))
        if specialFloat(a.toDouble) || specialFloat(b.toDouble) =>
      java.lang.Double.compare(a.toDouble, b.toDouble) == 0
    case (Cell.List(a), Cell.List(b)) =>
      a.sizeCompare(b) == 0 && a.zip(b).forall((x, y) => sameCell(x, y))
    case (Cell.Struct(a), Cell.Struct(b)) =>
      a.cells.sizeCompare(b.cells) == 0 && a.cells.zip(b.cells).forall((x, y) => sameCell(x, y))
    case _ =>
      (numeric(left), numeric(right)) match
        case (Some(a), Some(b)) => a.compareTo(b) == 0
        case _ => left == right

  private def specialFloat(value: Double): Boolean = value.isNaN || value.isInfinite

  private def numeric(cell: Cell): Option[java.math.BigDecimal] = cell match
    case Cell.Int32(value) => Some(java.math.BigDecimal.valueOf(value.toLong))
    case Cell.Int64(value) => Some(java.math.BigDecimal.valueOf(value))
    case Cell.Float64(value) => Some(java.math.BigDecimal.valueOf(value))
    case Cell.Float32(value) => Some(java.math.BigDecimal.valueOf(value.toDouble))
    case Cell.Decimal(_, scale, unscaled) => Some(java.math.BigDecimal.valueOf(unscaled, scale))
    case Cell.WideDecimal(_, scale, unscaled) => Some(new java.math.BigDecimal(unscaled, scale))
    case _ => None

/**
 * SQL suites with one pinned fixture: the family's repeated `same` read over the suite's own
 * tables. Suites keep their tables, expected rows, and DuckDB pins; only the wrapper moves.
 */
trait SqlFixtureCheck extends SqlQueryCheck:

  /** The suite's pinned input fixture. */
  protected def tables: Map[String, Dataset[Row]]

  /** [[SqlQueryCheck.agreePaths]] over the suite's tables. */
  protected def same(sql: String, expected: List[Vector[Cell]]): String =
    agreePaths(sql, expected, tables)
