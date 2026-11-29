package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/** A second sort key may descend. A tie keeps the input order. */
class TestSqlOrder extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultShufflePartitions = 2,
    spillEnabled = false,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(base)

  override def afterEach(): Unit =
    ScarletConf.set(original)
    ()

  "two descending keys" should "order the second key down and keep a tie" in {
    run("select id, k, n from t order by k desc, n desc") shouldBe List(
      Vector(Cell.Int32(13), Cell.Utf8("b"), Cell.Int32(2)),
      Vector(Cell.Int32(14), Cell.Utf8("b"), Cell.Int32(1)),
      Vector(Cell.Int32(12), Cell.Utf8("a"), Cell.Int32(3)),
      Vector(Cell.Int32(10), Cell.Utf8("a"), Cell.Int32(1)),
      Vector(Cell.Int32(11), Cell.Utf8("a"), Cell.Int32(1)),
    )
  }

  "a descending first key" should "keep the second key ascending" in {
    run("select id, k, n from t order by k desc, n") shouldBe List(
      Vector(Cell.Int32(14), Cell.Utf8("b"), Cell.Int32(1)),
      Vector(Cell.Int32(13), Cell.Utf8("b"), Cell.Int32(2)),
      Vector(Cell.Int32(10), Cell.Utf8("a"), Cell.Int32(1)),
      Vector(Cell.Int32(11), Cell.Utf8("a"), Cell.Int32(1)),
      Vector(Cell.Int32(12), Cell.Utf8("a"), Cell.Int32(3)),
    )
  }

  "three keys" should "name the element" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select id from t order by k, n, id", tables)
    }
    failed.getMessage should include("OrderByElement")
  }

  /** Columnar and row. The statement's order is the assertion. */
  private def run(sql: String): List[Vector[Cell]] =
    val columnar = cells(sql, columnar = true)
    val plain = cells(sql, columnar = false)
    columnar shouldBe plain
    columnar

  private def cells(sql: String, columnar: Boolean): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(result) =>
        val shape = ColumnarPlanner.lower(result.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(10, 11, 12, 13, 14)),
          WideInput.strings("k", Array("a", "a", "a", "b", "b")),
          WideInput.ints("n", Array(1, 1, 3, 2, 1)),
        ),
        1,
      ),
    )
