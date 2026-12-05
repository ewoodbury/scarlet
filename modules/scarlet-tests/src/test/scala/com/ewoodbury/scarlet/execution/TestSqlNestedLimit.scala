package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * Adjacent LIMIT / OFFSET clauses fuse into one skip and one count. A sort between two limits
 * stays in place. Rows match optimize off, the row path, and DuckDB.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
class TestSqlNestedLimit extends AnyFlatSpec with BeforeAndAfterEach with SqlQueryCheck:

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

  // ids 1..8
  "a limit over a derived limit" should "keep the tighter count under one limit" in {
    val sql = "select id from (select id from ids order by id limit 5) t limit 3"
    same(sql, ints(1, 2, 3)) shouldBe "WideLimit(WideSort(Scan))"
  }

  it should "add the offsets into one skip" in {
    val sql =
      "select id from (select id from ids order by id limit 5 offset 2) t limit 3 offset 1"
    same(sql, ints(4, 5, 6)) shouldBe "WideLimit(3,WideSort(Scan))"
  }

  it should "keep both limits when a new order sits between them" in {
    val sql =
      "select id from (select id from ids order by id limit 5) t order by id desc limit 3"
    same(sql, ints(5, 4, 3)) shouldBe "WideLimit(WideSort(WideLimit(WideSort(Scan))))"
  }

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "ids" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8))),
        1,
      ),
    )
