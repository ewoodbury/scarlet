package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * ORDER BY of an arithmetic expression computes the key, sorts, then drops the extra column. A
 * bare integer is a 1-based select-list position. Rows match optimize off, the row path, and
 * DuckDB.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
class TestSqlOrderExpr extends AnyFlatSpec with BeforeAndAfterEach with SqlQueryCheck:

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

  private def same(sql: String, expected: List[Vector[Cell]]): String =
    val (columnar, shape) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    val (rowPath, _) = rows(sql, tables, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape

  private def ints(values: Int*): List[Vector[Cell]] =
    values.toList.map(v => Vector(Cell.Int32(v)))

  // t: (1,30) (2,10) (3,20)
  "an ordered expression" should "sort by the computed key and drop it" in {
    val sql = "select id from t order by v + 1"
    val shape = same(sql, ints(2, 3, 1))
    shape should include("WideSort")
    shape should include("WideCompute")
  }

  it should "honor a descending expression" in {
    val sql = "select id from t order by v + 1 desc"
    same(sql, ints(1, 3, 2)) should include("WideSort")
  }

  it should "treat a bare integer as a select-list position" in {
    val sql = "select v from t order by 1"
    same(sql, ints(10, 20, 30)) should include("WideSort")
  }

  it should "name an out-of-range position" in {
    refused("select v from t order by 2", "OrderByElement", tables)
  }

  "an ordered expression over a union all" should "sort by the computed key and drop it" in {
    val sql = "select id from t union all select id from t order by 40 - id, id"
    val shape = same(sql, ints(3, 3, 2, 2, 1, 1))
    shape should include("WideSort")
    shape should include("WideCompute")
    shape should include("Union")
  }

  it should "treat a bare integer as an output position" in {
    val sql = "select v from t union all select v from t order by 1"
    same(sql, ints(10, 10, 20, 20, 30, 30)) should include("WideSort")
  }

  it should "name an out-of-range position" in {
    refused("select v from t union all select v from t order by 2", "OrderByElement", tables)
  }

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 3)), WideInput.ints("v", Array(30, 10, 20))),
        1,
      ),
    )
