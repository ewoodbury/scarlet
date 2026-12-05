package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * `upper` is a GROUP BY key when that key is selected, including by alias or by repeating the
 * call. A non-key column in the select list stays refused.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
class TestSqlGroupUpper extends AnyFlatSpec with BeforeAndAfterEach with SqlQueryCheck:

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

  "upper as a group key" should "group by the selected call" in {
    val sql = "select upper(s) as k, count(*) as c from t group by upper(s) order by k"
    same(sql, groups) should include("WideCompute")
  }

  it should "group by the select alias" in {
    val sql = "select upper(s) as k, count(*) as c from t group by k order by k"
    same(sql, groups) should include("WideCompute")
  }

  private val groups = List(
    Vector(Cell.Utf8("A"), Cell.Int64(2L)),
    Vector(Cell.Utf8("B"), Cell.Int64(1L)),
  )

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(WideInput.strings("s", Array("a", "A", "b"))),
        1,
      ),
    )
