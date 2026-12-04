package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * Non-recursive SQL WITH clauses bind as named selects. Results match optimize off, the row path,
 * and a small DuckDB oracle. Recursive WITH still names the node.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlCte extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "a cte" should "bind the named select" in {
    val sql = "with t as (select id from ids) select id from t order by id"
    val expected = List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
    val (columnar, _) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    val (rowPath, _) = rows(sql, tables, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
  }

  "a filtered cte" should "keep the matching rows" in {
    val sql = "with t as (select id from ids where id > 1) select id from t order by id"
    val (columnar, _) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    columnar shouldBe List(Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
  }

  "a later cte" should "use an earlier one" in {
    val sql =
      """with first as (select id from ids where id < 3),
        |     second as (select id from first where id > 1)
        |select id from second order by id""".stripMargin
    val (columnar, _) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    columnar shouldBe List(Vector(Cell.Int32(2)))
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
  }

  "a cte with column aliases" should "use the listed names" in {
    val sql = "with t(n) as (select id from ids) select n from t order by n"
    val (columnar, _) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
  }

  "a cte in a union" should "feed both arms" in {
    val sql =
      """with t as (select id from ids where id = 1)
        |select id from t
        |union all
        |select id from t
        |order by id""".stripMargin
    val (columnar, shape) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(1)))
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape should include("Union")
  }

  "a recursive cte" should "name the node" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        "with recursive t as (select id from ids union all select id from t) select id from t",
        tables,
      )
    }
    thrown.getMessage should include("WithItem")
  }

  "a duplicate cte name" should "be refused" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        "with t as (select id from ids), t as (select id from ids) select id from t",
        tables,
      )
    }
    thrown.getMessage should include("duplicate CTE name")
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
      "ids" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 3))),
        1,
      ),
    )
