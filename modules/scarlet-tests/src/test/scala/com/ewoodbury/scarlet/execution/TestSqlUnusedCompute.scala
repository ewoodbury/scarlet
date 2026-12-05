package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * A derived select that computes a column the outer query does not read drops that compute. Rows
 * match optimize off, the row path, and DuckDB.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
class TestSqlUnusedCompute extends AnyFlatSpec with BeforeAndAfterEach with SqlQueryCheck:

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

  "a project over a derived compute" should "drop the unread expression" in {
    val sql = "select id from (select id, id + 1 as n from ids) t"
    val shape = same(sql, ints(1, 2, 3))
    shape should not include "WideCompute"
    shape shouldBe "WideProject(WideProject(Scan))"
  }

  it should "drop the unread expression under an order by" in {
    val sql = "select id from (select id, id + 1 as n from ids) t order by id"
    val shape = same(sql, ints(1, 2, 3))
    shape should not include "WideCompute"
    shape shouldBe "WideProject(WideSort(WideProject(Scan)))"
  }

  it should "keep the compute when the order by reads it" in {
    val sql = "select id from (select id, id + 1 as n from ids) t order by n"
    same(sql, ints(1, 2, 3)) should include("WideCompute")
  }

  it should "keep the compute when the outer query reads it" in {
    val sql = "select n from (select id, id + 1 as n from ids) t order by n"
    same(sql, ints(2, 3, 4)) should include("WideCompute")
  }

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "ids" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 3))),
        1,
      ),
    )
