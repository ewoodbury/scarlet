package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Memory-limit accounting for window evaluation (row and columnar), COUNT(DISTINCT), and
 * INTERSECT/EXCEPT set operations (assignment 715).
 */
final class TestWindowDistinctMemoryLimit715
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycleNoClear:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        spillEnabled = false,
      ),
    )

  private val oneByte = QueryOptions(memoryLimitBytes = Some(1L))

  private def data(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 1, 2, 0), Array(true, true, true, false)),
        WideInput.nullableInts("v", Array(10, 20, 10, 0), Array(true, true, true, false)),
      ),
      1,
    )

  private def rightData(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 3, 0), Array(true, true, false)),
        WideInput.nullableInts("v", Array(10, 30, 0), Array(true, true, false)),
      ),
      1,
    )

  private def emptyData(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array.emptyIntArray),
        WideInput.ints("v", Array.emptyIntArray),
      ),
      1,
    )

  private def collectRows(
      sql: String,
      tables: Map[String, Dataset[Row]],
      options: QueryOptions = QueryOptions(),
  ): Vector[Vector[Cell]] =
    Sql.run(sql, tables, Seq.empty, options) match
      case QueryResult.Rows(rows) => rows.collect(options).map(_.cells).toVector
      case QueryResult.Value(value, _) => fail(s"expected rows, got $value")

  private def checkParity(sql: String, tables: Map[String, Dataset[Row]]): Vector[Vector[Cell]] =
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
    val columnar = collectRows(sql, tables)
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    val rowPath = collectRows(sql, tables)
    columnar shouldBe rowPath
    columnar

  "window evaluation" should "honor memoryLimitBytes on both columnar and row paths" in {
    val tables = Map("t" -> data())
    val sql = "select k, v, row_number() over (partition by k order by v) as rn from t"

    EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
    val colEx = intercept[MemoryLimitExceededException] {
      val _ = collectRows(sql, tables, oneByte)
    }
    colEx.limitBytes shouldBe 1L

    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    val rowEx = intercept[MemoryLimitExceededException] {
      val _ = collectRows(sql, tables, oneByte)
    }
    rowEx.limitBytes shouldBe 1L

    checkParity(sql, tables).size shouldBe 4
    checkParity(sql, Map("t" -> emptyData())) shouldBe Vector.empty[Vector[Cell]]
  }

  "COUNT(DISTINCT)" should "honor memoryLimitBytes and match row path without a limit" in {
    val tables = Map("t" -> data())
    val sql = "select count(distinct v) from t"

    EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
    val ex = intercept[MemoryLimitExceededException] {
      val _ = Sql.run(sql, tables, Seq.empty, oneByte)
    }
    ex.limitBytes shouldBe 1L

    EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
    val col = Sql.run(sql, tables) match
      case QueryResult.Value(Some(v), _) => v
      case other => fail(s"expected scalar, got $other")
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    val row = Sql.run(sql, tables) match
      case QueryResult.Value(Some(v), _) => v
      case other => fail(s"expected scalar, got $other")
    col shouldBe 2L
    col shouldBe row

    EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
    val emptyVal = Sql.run(sql, Map("t" -> emptyData())) match
      case QueryResult.Value(Some(v), _) => v
      case other => fail(s"expected scalar, got $other")
    emptyVal shouldBe 0L
  }

  "INTERSECT and EXCEPT" should "honor memoryLimitBytes and match row path without a limit" in {
    val tables = Map("a" -> data(), "b" -> rightData())
    val intersectSql = "select k, v from a intersect select k, v from b"
    val exceptSql = "select k, v from a except select k, v from b"

    EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
    intercept[MemoryLimitExceededException] {
      val _ = collectRows(intersectSql, tables, oneByte)
    }.limitBytes shouldBe 1L

    intercept[MemoryLimitExceededException] {
      val _ = collectRows(exceptSql, tables, oneByte)
    }.limitBytes shouldBe 1L

    checkParity(intersectSql, tables).size shouldBe 2
    checkParity(exceptSql, tables).size shouldBe 2

    val emptyTables = Map("a" -> emptyData(), "b" -> emptyData())
    checkParity(intersectSql, emptyTables) shouldBe Vector.empty[Vector[Cell]]
    checkParity(exceptSql, emptyTables) shouldBe Vector.empty[Vector[Cell]]
  }

end TestWindowDistinctMemoryLimit715
