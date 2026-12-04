package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * TPC-H 13: customers ranked by how many orders they placed, after a left outer join that drops
 * comments matching special requests. A customer with no remaining order stays at count zero.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlQ13 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "query 13" should "rank customers by how many orders they placed" in {
    val expected = List(
      Vector(Cell.Int64(0L), Cell.Int64(3L)),
      Vector(Cell.Int64(2L), Cell.Int64(2L)),
      Vector(Cell.Int64(1L), Cell.Int64(2L)),
    )
    val (columnar, shape) = rows(optimize = true)
    val (plain, _) = rows(optimize = false)
    val (rowPath, _) = rows(optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape shouldBe "WideProject(WideSort(WideGroup(WideProject(WideGroupList(WideBroadcastLeftJoin(Scan,WideFilter2(Scan)))))))"
  }

  private def rows(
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

  private def sql: String =
    """select c_count, count(*) as custdist
      |from (
      |  select c_custkey, count(o_orderkey) as c_count
      |  from customer left outer join orders on c_custkey = o_custkey
      |  and o_comment not like '%special%requests%'
      |  group by c_custkey
      |) as c_orders (c_custkey, c_count)
      |group by c_count
      |order by custdist desc, c_count desc""".stripMargin

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "customer" -> columns(WideInput.ints("c_custkey", Array(1, 2, 3, 4, 5, 6, 7))),
      "orders" -> columns(
        WideInput.ints("o_orderkey", Array(10, 11, 12, 13, 14, 15, 16, 17, 18)),
        WideInput.ints("o_custkey", Array(1, 1, 1, 2, 3, 3, 4, 6, 7)),
        WideInput.nullableStrings(
          "o_comment",
          Array(
            "ok",
            "special requests",
            "hello",
            "special requests only",
            "fine",
            "also",
            "gone",
            "ok",
            "ship",
          ),
          Array(true, true, true, true, true, true, false, true, true),
        ),
      ),
    )

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 1)
