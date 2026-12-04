package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * SQL INTERSECT and EXCEPT of compatible selects lower onto ColumnStage. Results match optimize
 * off, the row path, and a small DuckDB oracle. INTERSECT ALL and EXCEPT ALL keep or subtract
 * copies by multiplicity, in left order.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlIntersect extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "an intersect" should "keep left rows that appear on the right" in {
    val sql = "select id from left_ids intersect select id from both_ids order by id"
    val expected = List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
    val (columnar, shape) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    val (rowPath, _) = rows(sql, tables, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape should include("WideIntersect")
  }

  "an intersect of disjoint arms" should "be empty" in {
    val sql = "select id from left_ids intersect select id from right_ids order by id"
    val (columnar, shape) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    columnar shouldBe List.empty[Vector[Cell]]
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape should include("WideIntersect")
  }

  "an intersect of duplicates" should "keep the first left copy" in {
    val sql = "select id from dups intersect select id from both_ids order by id"
    val (columnar, _) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    val (rowPath, _) = rows(sql, tables, optimize = true, columnar = false)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
  }

  "an except" should "keep left rows that do not appear on the right" in {
    val sql = "select id from left_ids except select id from both_ids order by id"
    val expected = List(Vector(Cell.Int32(3)))
    val (columnar, shape) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    val (rowPath, _) = rows(sql, tables, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape should include("WideExcept")
  }

  "an except of an empty right" should "keep the distinct left" in {
    val sql = "select id from dups except select id from empty_ids order by id"
    val (columnar, shape) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape should include("WideExcept")
  }

  "an intersect of nulls" should "keep one null" in {
    val sql = "select id from nullable_left intersect select id from nullable_right order by id"
    val (columnar, _) = rows(sql, nullable, optimize = true)
    val (plain, _) = rows(sql, nullable, optimize = false)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Null))
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, nullable, Set.empty)) shouldBe true
  }

  "an except of nulls" should "drop a null that appears on the right" in {
    val sql = "select id from nullable_left except select id from nullable_right order by id"
    val (columnar, _) = rows(sql, nullable, optimize = true)
    val (plain, _) = rows(sql, nullable, optimize = false)
    columnar shouldBe List(Vector(Cell.Int32(3)))
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, nullable, Set.empty)) shouldBe true
  }

  "an intersect with a limit" should "keep the first ordered rows" in {
    val sql =
      "select id from left_ids intersect select id from both_ids order by id limit 1"
    val (columnar, shape) = rows(sql, tables, optimize = true)
    columnar shouldBe List(Vector(Cell.Int32(1)))
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape should include("WideLimit")
    shape should include("WideIntersect")
  }

  "an intersect of partitioned scans" should "keep shared values" in {
    val sql = "select id from split_left intersect select id from split_right order by id"
    val (columnar, shape) = rows(sql, split, optimize = true)
    val (plain, _) = rows(sql, split, optimize = false)
    val (rowPath, _) = rows(sql, split, optimize = true, columnar = false)
    columnar shouldBe List(Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, split, Set.empty)) shouldBe true
    shape should include("WideIntersect")
  }

  "intersect all" should "keep one copy per matching pair" in {
    val sql = "select id from dups intersect all select id from both_dups order by id"
    val expected = List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
    )
    val (columnar, shape) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    val (rowPath, _) = rows(sql, tables, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape should include("WideIntersect")
  }

  "except all" should "subtract multiplicities and keep leftover left copies" in {
    val sql = "select id from dups except all select id from both_ids order by id"
    val expected = List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
    val (columnar, shape) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    val (rowPath, _) = rows(sql, tables, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape should include("WideExcept")
  }

  "an intersect all of nulls" should "keep one null per matching pair" in {
    val sql =
      "select id from nullable_left intersect all select id from nullable_right order by id"
    val (columnar, shape) = rows(sql, nullable, optimize = true)
    val (plain, _) = rows(sql, nullable, optimize = false)
    val (rowPath, _) = rows(sql, nullable, optimize = true, columnar = false)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Null))
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nullable, Set.empty)) shouldBe true
    shape should include("WideIntersect")
  }

  "an except all of nulls" should "leave a leftover null" in {
    val sql = "select id from nullable_left except all select id from nullable_right order by id"
    val (columnar, shape) = rows(sql, nullable, optimize = true)
    val (plain, _) = rows(sql, nullable, optimize = false)
    val (rowPath, _) = rows(sql, nullable, optimize = true, columnar = false)
    columnar shouldBe List(Vector(Cell.Int32(3)), Vector(Cell.Null))
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nullable, Set.empty)) shouldBe true
    shape should include("WideExcept")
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
    case Cell.Decimal(_, scale, unscaled) => Some(java.math.BigDecimal.valueOf(unscaled, scale))
    case _ => None

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "left_ids" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 3))),
        1,
      ),
      "right_ids" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(4, 5))),
        1,
      ),
      "both_ids" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2))),
        1,
      ),
      "dups" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 1, 2, 3, 2))),
        1,
      ),
      "both_dups" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 1, 2))),
        1,
      ),
      "empty_ids" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array.empty[Int])),
        1,
      ),
    )

  private def nullable: Map[String, DistCollection[WideRow]] =
    Map(
      "nullable_left" -> DistCollection.ofColumns(
        Vector(WideInput.nullableInts("id", Array(1, 0, 3, 0), Array(true, false, true, false))),
        1,
      ),
      "nullable_right" -> DistCollection.ofColumns(
        Vector(WideInput.nullableInts("id", Array(1, 0), Array(true, false))),
        1,
      ),
    )

  private def split: Map[String, DistCollection[WideRow]] =
    Map(
      "split_left" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 3, 2))),
        2,
      ),
      "split_right" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(2, 3, 4, 3))),
        2,
      ),
    )
