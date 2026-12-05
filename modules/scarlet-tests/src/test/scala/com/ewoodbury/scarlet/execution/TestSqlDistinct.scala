package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * SQL SELECT DISTINCT of the select list lowers onto ColumnStage through Rel.Distinct. Results
 * match optimize off, the row path, and a small DuckDB oracle. DISTINCT ON still names the node.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlDistinct extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "a select distinct" should "keep each value once and lower" in {
    val sql = "select distinct id from dups order by id"
    val expected = List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
    val (columnar, shape) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    val (rowPath, _) = rows(sql, tables, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape should include("WideDistinct")
  }

  "a select distinct of two columns" should "keep each pair once" in {
    val sql = "select distinct id, name from pairs order by id, name"
    val (columnar, shape) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    val (rowPath, _) = rows(sql, tables, optimize = true, columnar = false)
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Utf8("a")),
      Vector(Cell.Int32(1), Cell.Utf8("b")),
      Vector(Cell.Int32(2), Cell.Utf8("a")),
    )
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape should include("WideDistinct")
  }

  "a select distinct that drops a column" should "dedupe the projected list" in {
    val sql = "select distinct id from pairs order by id"
    val (columnar, shape) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape should include("WideDistinct")
    shape should include("WideProject")
  }

  "a select distinct of nulls" should "count one null and one present value" in {
    val sql = "select distinct id from nullable_ids"
    counted(sql, nullable) shouldBe 2L
  }

  "a select distinct of two columns" should "count each pair" in {
    val sql = "select distinct id, name from pairs"
    counted(sql, tables) shouldBe 3L
  }

  "a select distinct of nulls" should "keep one null" in {
    val sql = "select distinct id from nullable_ids order by id"
    val (columnar, _) = rows(sql, nullable, optimize = true)
    val (plain, _) = rows(sql, nullable, optimize = false)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Null))
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, nullable, Set.empty)) shouldBe true
  }

  "a select distinct with a limit" should "keep the first ordered rows" in {
    val sql = "select distinct id from dups order by id limit 2"
    val (columnar, shape) = rows(sql, tables, optimize = true)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape should include("WideLimit")
    shape should include("WideDistinct")
  }

  "a select distinct of a partitioned scan" should "keep each value once" in {
    val sql = "select distinct id from split_ids order by id"
    val (columnar, shape) = rows(sql, split, optimize = true)
    val (plain, _) = rows(sql, split, optimize = false)
    val (rowPath, _) = rows(sql, split, optimize = true, columnar = false)
    columnar shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, split, Set.empty)) shouldBe true
    shape should include("WideDistinct")
  }

  "a derived select distinct" should "keep each value once" in {
    val sql = "select n from (select distinct id as n from dups) t order by n"
    val (columnar, shape) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape should include("WideDistinct")
  }

  "distinct on" should "name the node" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select distinct on (id) id from dups", tables)
    }
    thrown.getMessage should include("Distinct")
  }

  "a select distinct ordered by a dropped column" should "name the node" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select distinct id from pairs order by name", tables)
    }
    thrown.getMessage should include("OrderByElement")
  }

  private def counted(
      sql: String,
      input: Map[String, DistCollection[WideRow]],
  ): Long =
    ScarletConf.set(base)
    Sql.run(sql, input) match
      case SqlResult.Rows(result) =>
        val rows = result.collect()
        result.count() shouldBe rows.size.toLong
        rows.size.toLong
      case SqlResult.Value(_, _) => fail("expected rows")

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
      "dups" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 1, 3, 2))),
        1,
      ),
      "pairs" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 1, 1, 2)),
          WideInput.strings("name", Array("a", "b", "a", "a")),
        ),
        1,
      ),
    )

  private def nullable: Map[String, DistCollection[WideRow]] =
    Map(
      "nullable_ids" -> DistCollection.ofColumns(
        Vector(WideInput.nullableInts("id", Array(1, 0, 1, 0), Array(true, false, true, false))),
        1,
      ),
    )

  private def split: Map[String, DistCollection[WideRow]] =
    Map(
      "split_ids" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 1, 3, 2, 3))),
        2,
      ),
    )
