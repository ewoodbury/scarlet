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

  // dups: 1,1,2,2,2,3,3   others: 1,2,2,4,1
  "an ordered expression over a union" should "dedupe then sort by the computed key" in {
    val sql = "select id from dups union select id from others order by 10 - id"
    val shape = same(sql, ints(4, 3, 2, 1))
    shape should include("WideSort")
    shape should include("WideCompute")
    shape should include("WideDistinct")
  }

  "an ordered expression over an intersect" should "sort the shared values" in {
    val sql = "select id from dups intersect select id from others order by 10 - id"
    same(sql, ints(2, 1)) should include("WideIntersect")
  }

  "an ordered expression over an intersect all" should "sort the shared copies" in {
    val sql = "select id from dups intersect all select id from others order by 10 - id"
    same(sql, ints(2, 2, 1, 1)) should include("WideIntersect")
  }

  "an ordered expression over an except" should "sort the leftover values" in {
    val sql = "select id from dups except select id from others order by 10 - id"
    same(sql, ints(3)) should include("WideExcept")
  }

  "an ordered expression over an except all" should "sort the leftover copies" in {
    val sql = "select id from dups except all select id from others order by 10 - id"
    same(sql, ints(3, 3, 2)) should include("WideExcept")
  }

  it should "treat a bare integer as an output position" in {
    val sql = "select id from dups intersect select id from others order by 1"
    same(sql, ints(1, 2)) should include("WideSort")
  }

  "an ordered expression over a distinct" should "sort the unique values and drop the key" in {
    val sql = "select distinct id from dups order by 10 - id"
    val shape = same(sql, ints(3, 2, 1))
    shape should include("WideSort")
    shape should include("WideCompute")
    shape should include("WideDistinct")
  }

  it should "treat a bare integer as a select-list position" in {
    val sql = "select distinct id from dups order by 1"
    same(sql, ints(1, 2, 3)) should include("WideDistinct")
  }

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 3)), WideInput.ints("v", Array(30, 10, 20))),
        1,
      ),
      "dups" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 1, 2, 2, 2, 3, 3))),
        1,
      ),
      "others" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 2, 4, 1))),
        1,
      ),
    )
