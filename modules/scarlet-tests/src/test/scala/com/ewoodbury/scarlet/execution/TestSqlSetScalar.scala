package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * A scalar arm of UNION, INTERSECT, or EXCEPT is one row of that long. DISTINCT drops a repeated
 * total; ALL keeps both copies.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
class TestSqlSetScalar extends AnyFlatSpec with BeforeAndAfterEach with SqlQueryCheck:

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

  "a union of counts" should "keep one copy of the total" in {
    same("select count(*) from t union select count(*) from t", List(Vector(Cell.Int64(4L))))
  }

  "a union all of counts" should "keep both copies" in {
    same(
      "select count(*) from t union all select count(*) from t",
      List(Vector(Cell.Int64(4L)), Vector(Cell.Int64(4L))),
    )
  }

  "a union of different counts" should "keep both totals in order" in {
    same(
      "select count(*) as n from t union select count(*) from dups order by n",
      List(Vector(Cell.Int64(4L)), Vector(Cell.Int64(7L))),
    )
  }

  "an intersect of counts" should "keep the shared total" in {
    same("select count(*) from t intersect select count(*) from t", List(Vector(Cell.Int64(4L))))
  }

  "an except of different counts" should "keep the left total" in {
    same("select count(*) from t except select count(*) from dups", List(Vector(Cell.Int64(4L))))
  }

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 3, 4))),
        1,
      ),
      "dups" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 1, 2, 2, 2, 3, 3))),
        1,
      ),
    )
