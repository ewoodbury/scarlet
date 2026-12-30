package com.ewoodbury.scarlet.execution

import org.scalacheck.{Gen, Prop, Test}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Property tests for SQL three-valued logic (assignment 1310). Generated nullable BOOLEAN and INT
 * columns are checked against an independent Scala reference model and the DuckDB oracle, through
 * [[SqlQueryCheck.duckPaths]] (optimize on and off, row path, and DuckDB). A fixed initial seed
 * keeps CI deterministic; a failure prints the seed and the result.
 *
 * Bare boolean columns (`select a and b`, `where a`) and the literal `IS DISTINCT FROM` syntax are
 * refused by the engine today, so boolean operands are written as `a = true` and distinctness is
 * checked through its equivalent supported formula. See the pinned refusal test below and the
 * Results section of the assignment.
 */
final class TestPropertyNullLogic1310
    extends AnyFlatSpec
    with SqlQueryCheck
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private type Bool = Option[Boolean]
  private type IntVal = Option[Int]

  private def gtRef(left: IntVal, right: IntVal): Bool =
    (left, right) match
      case (Some(a), Some(b)) => Some(a > b)
      case _ => None

  private def boolCell(value: Bool): Cell = value match
    case Some(flag) => Cell.Bool(flag)
    case None => Cell.Null

  private def intCell(value: IntVal): Cell = value match
    case Some(number) => Cell.Int32(number)
    case None => Cell.Null

  private def andRef(left: Bool, right: Bool): Bool =
    (left, right) match
      case (Some(false), _) | (_, Some(false)) => Some(false)
      case (Some(true), Some(true)) => Some(true)
      case _ => None

  private def orRef(left: Bool, right: Bool): Bool =
    (left, right) match
      case (Some(true), _) | (_, Some(true)) => Some(true)
      case (Some(false), Some(false)) => Some(false)
      case _ => None

  private def notRef(value: Bool): Bool = value.map(!_)

  private def eqRef(left: IntVal, right: IntVal): Bool =
    (left, right) match
      case (Some(a), Some(b)) => Some(a == b)
      case _ => None

  private def ltRef(left: IntVal, right: IntVal): Bool =
    (left, right) match
      case (Some(a), Some(b)) => Some(a < b)
      case _ => None

  private def neRef(left: IntVal, right: IntVal): Bool =
    (left, right) match
      case (Some(a), Some(b)) => Some(a != b)
      case _ => None

  private def distinctRef(left: IntVal, right: IntVal): Bool =
    (left, right) match
      case (Some(a), Some(b)) => Some(a != b)
      case (None, None) => Some(false)
      case _ => Some(true)

  private val boolGen: Gen[Bool] = Gen.oneOf(Vector(None, Some(true), Some(false)))
  private val intGen: Gen[IntVal] = Gen.option(Gen.choose(-10, 10))

  private case class RowData(a: Bool, b: Bool, x: IntVal, y: IntVal)

  private val rowGen: Gen[RowData] =
    for
      a <- boolGen
      b <- boolGen
      x <- intGen
      y <- intGen
    yield RowData(a, b, x, y)

  private val rowsGen: Gen[Vector[RowData]] =
    Gen.choose(1, 4).flatMap(count => Gen.listOfN(count, rowGen).map(_.toVector))

  private def table(rows: Vector[RowData]): Map[String, Dataset[Row]] =
    Map(
      "t" -> Dataset.fromColumns(
        Vector(
          Column.int32("id", rows.indices.toArray),
          Column.nullableBool(
            "a",
            rows.map(_.a.getOrElse(false)).toArray,
            rows.map(_.a.isDefined).toArray,
          ),
          Column.nullableBool(
            "b",
            rows.map(_.b.getOrElse(false)).toArray,
            rows.map(_.b.isDefined).toArray,
          ),
          Column.nullableInt32(
            "x",
            rows.map(_.x.getOrElse(0)).toArray,
            rows.map(_.x.isDefined).toArray,
          ),
          Column.nullableInt32(
            "y",
            rows.map(_.y.getOrElse(0)).toArray,
            rows.map(_.y.isDefined).toArray,
          ),
        ),
      ),
    )

  private def check(
      sql: String,
      expected: Vector[Vector[Cell]],
      input: Map[String, Dataset[Row]],
  ): Unit =
    duckPaths(sql, input)._1 shouldBe expected.toList

  private def run(prop: Prop): Unit =
    val result = Test.check(
      Test.Parameters.default
        .withInitialSeed(0xc0ffee)
        .withMinSuccessfulTests(100)
        .withMaxSize(100),
      prop,
    )
    if result.status != Test.Passed then fail(s"property failed (initial seed 0xC0FFEE): $result")

  /** Boolean operands are comparisons: bare boolean columns and `= true` are refused today. */
  private def pRef(row: RowData): Bool = gtRef(row.x, Some(0))
  private def qRef(row: RowData): Bool = ltRef(row.y, Some(0))

  "AND" should "match the three-valued truth table" in {
    run(
      Prop.forAll(rowsGen) { rows =>
        val expected = rows.zipWithIndex.map { case (row, index) =>
          Vector(boolCell(andRef(pRef(row), qRef(row))), Cell.Int32(index))
        }
        check("select (x > 0) and (y < 0), id from t order by id", expected, table(rows))
        true
      },
    )
  }

  it should "match the three-valued truth table for OR" in {
    run(
      Prop.forAll(rowsGen) { rows =>
        val expected = rows.zipWithIndex.map { case (row, index) =>
          Vector(boolCell(orRef(pRef(row), qRef(row))), Cell.Int32(index))
        }
        check("select (x > 0) or (y < 0), id from t order by id", expected, table(rows))
        true
      },
    )
  }

  "NOT" should "match the three-valued truth table" in {
    run(
      Prop.forAll(rowsGen) { rows =>
        val expected = rows.zipWithIndex.map { case (row, index) =>
          Vector(boolCell(notRef(pRef(row))), Cell.Int32(index))
        }
        check("select not (x > 0), id from t order by id", expected, table(rows))
        true
      },
    )
  }

  "comparisons" should "be NULL when either side is NULL" in {
    run(
      Prop.forAll(rowsGen) { rows =>
        val expected = rows.zipWithIndex.map { case (row, index) =>
          Vector(
            boolCell(eqRef(row.x, row.y)),
            boolCell(ltRef(row.x, row.y)),
            boolCell(neRef(row.x, row.y)),
            Cell.Int32(index),
          )
        }
        check("select x = y, x < y, x <> y, id from t order by id", expected, table(rows))
        true
      },
    )
  }

  "IS NULL" should "treat NULL as a value" in {
    run(
      Prop.forAll(rowsGen) { rows =>
        val expected = rows.zipWithIndex.map { case (row, index) =>
          Vector(Cell.Bool(row.x.isEmpty), Cell.Bool(row.a.isEmpty), Cell.Int32(index))
        }
        check("select x is null, a is null, id from t order by id", expected, table(rows))
        true
      },
    )
  }

  "IS DISTINCT FROM" should "match the reference model through its equivalent formula" in {
    run(
      Prop.forAll(rowsGen) { rows =>
        val expected = rows.zipWithIndex.map { case (row, index) =>
          Vector(boolCell(distinctRef(row.x, row.y)), Cell.Int32(index))
        }
        check(
          "select ((x is null and y is not null) or (x is not null and y is null) or (x <> y and x is not null and y is not null)), id from t order by id",
          expected,
          table(rows),
        )
        true
      },
    )
  }

  "COALESCE" should "take the first non-NULL argument" in {
    run(
      Prop.forAll(rowsGen) { rows =>
        val expected = rows.zipWithIndex.map { case (row, index) =>
          Vector(
            boolCell(row.a.orElse(row.b)),
            intCell(row.x.orElse(row.y).orElse(Some(0))),
            Cell.Int32(index),
          )
        }
        check(
          "select coalesce(a, b), coalesce(x, y, 0), id from t order by id",
          expected,
          table(rows),
        )
        true
      },
    )
  }

  "WHERE" should "keep only rows whose condition is true" in {
    run(
      Prop.forAll(rowsGen) { rows =>
        val expected =
          rows.zipWithIndex.collect {
            case (row, index) if pRef(row).contains(true) => Vector(Cell.Int32(index))
          }
        check("select id from t where x > 0 order by id", expected, table(rows))
        true
      },
    )
  }

  it should "keep only rows whose AND condition is true" in {
    run(
      Prop.forAll(rowsGen) { rows =>
        val expected = rows.zipWithIndex.collect {
          case (row, index) if andRef(pRef(row), qRef(row)).contains(true) =>
            Vector(Cell.Int32(index))
        }
        check("select id from t where (x > 0) and (y < 0) order by id", expected, table(rows))
        true
      },
    )
  }

  "the literal IS DISTINCT FROM syntax" should "be refused (documented engine gap)" in {
    refused(
      "select x is distinct from y from t",
      "not supported",
      table(Vector(RowData(Some(true), None, Some(1), None))),
    )
  }

end TestPropertyNullLogic1310
