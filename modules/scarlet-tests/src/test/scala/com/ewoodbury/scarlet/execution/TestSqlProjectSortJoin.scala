package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * A project over a sort of a join moves below the sort when it keeps every sort key, then prunes
 * unread join columns. Rows match optimize off, the row path, and DuckDB.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
class TestSqlProjectSortJoin extends AnyFlatSpec with BeforeAndAfterEach with SqlQueryCheck:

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

  // lefts: (1,10) (2,20) (3,30)   rights: (1,30) (1,10) (2,20)
  "a project over a sorted join" should "keep the sort above a pruned join" in {
    val sql = "select v from lefts join rights on lefts.id = rights.id order by v"
    same(sql, ints(10, 20, 30)) shouldBe
      "WideSort(WideProject(WideBroadcastJoin(WideProject(Scan),Scan)))"
  }

  it should "keep the project above the sort when it orders by a dropped column" in {
    val sql = "select v from lefts join rights on lefts.id = rights.id order by n, v"
    same(sql, ints(10, 30, 20)) should startWith("WideProject(WideSort(")
  }

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "lefts" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 3)), WideInput.ints("n", Array(10, 20, 30))),
        1,
      ),
      "rights" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 1, 2)), WideInput.ints("v", Array(30, 10, 20))),
        1,
      ),
    )
