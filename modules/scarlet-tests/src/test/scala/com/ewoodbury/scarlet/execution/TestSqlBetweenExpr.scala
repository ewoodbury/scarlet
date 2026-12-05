package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * BETWEEN when the left side is not a plain column, or a bound is a column, is still inclusive on
 * both ends. A null on any side matches neither side.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
class TestSqlBetweenExpr extends AnyFlatSpec with BeforeAndAfterEach with SqlQueryCheck:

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

  // ids 0,1,2,3,4. `2 BETWEEN id AND 3` is `id <= 2 AND 2 <= 3` → 0,1,2
  "a literal between a column and a literal" should "keep both ends" in {
    same("select id from t where 2 between id and 3 order by id", ints(0, 1, 2))
  }

  "an expression between literals" should "keep both ends" in {
    same("select id from t where id + 1 between 2 and 4 order by id", ints(1, 2, 3))
  }

  "a column between a literal and a column" should "keep both ends" in {
    same("select id from pairs where id between 1 and hi order by id", ints(1, 2))
  }

  "not between an expression" should "drop both ends" in {
    same("select id from t where id + 1 not between 2 and 4 order by id", ints(0, 4))
  }

  "a null on a bound" should "drop that row" in {
    same("select id from nullable where id between 1 and hi order by id", ints(2, 3))
  }

  private def ints(values: Int*): List[Vector[Cell]] =
    values.toList.map(id => Vector(Cell.Int32(id)))

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(0, 1, 2, 3, 4))),
        1,
      ),
      "pairs" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(0, 1, 2, 3)),
          WideInput.ints("hi", Array(1, 2, 2, 1)),
        ),
        1,
      ),
      "nullable" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3)),
          WideInput.nullableInts("hi", Array(0, 3, 4), Array(false, true, true)),
        ),
        1,
      ),
    )
