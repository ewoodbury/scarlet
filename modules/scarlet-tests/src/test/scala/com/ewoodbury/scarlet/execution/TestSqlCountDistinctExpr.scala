package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * count(distinct <expr>) binds the expression, then the existing distinct-count path. Rows and
 * scalar values match optimize off, the row path, and DuckDB.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
class TestSqlCountDistinctExpr extends AnyFlatSpec with BeforeAndAfterEach with SqlQueryCheck:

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

  private def sameValue(sql: String, expected: Long): String =
    val (columnar, shape) = value(sql, optimize = true)
    val (plain, _) = value(sql, optimize = false)
    val (rowPath, _) = value(sql, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    DuckConformance.query(sql, tables, Set.empty) shouldBe List(Vector(Cell.Int64(expected)))
    shape

  private def value(sql: String, optimize: Boolean, columnar: Boolean = true): (Long, String) =
    ScarletConf.set(base.copy(optimize = optimize, columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Value(result, plan) =>
        (result, ColumnarPlanner.lower(plan).map(_.shape).getOrElse("none"))
      case SqlResult.Rows(_) => fail(s"expected a value: $sql")

  // dups: 1,1,2,2,2,3,3
  "count distinct of an expression" should "count the unique results" in {
    val shape = sameValue("select count(distinct id + 1) from dups", 3L)
    shape should include("WideCompute")
  }

  it should "skip a null result" in {
    sameValue("select count(distinct id + 1) from nullable_ids", 2L) should include("WideCompute")
  }

  "a grouped count distinct of an expression" should "count unique results per key" in {
    val sql = "select k, count(distinct v + 1) as n from pairs group by k order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(2L)),
      Vector(Cell.Int32(2), Cell.Int64(1L)),
    )
    same(sql, expected) should include("WideCompute")
  }

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "dups" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 1, 2, 2, 2, 3, 3))),
        1,
      ),
      "nullable_ids" -> DistCollection.ofColumns(
        Vector(
          WideInput.nullableInts("id", Array(1, 1, 2, 0), Array(true, true, true, false)),
        ),
        1,
      ),
      "pairs" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 1, 1, 2, 2)),
          WideInput.ints("v", Array(10, 10, 20, 30, 30)),
        ),
        1,
      ),
    )
