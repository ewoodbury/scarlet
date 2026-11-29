package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/** Grouped `count(column)` counts non-null values. `count(*)` still counts rows. */
class TestSqlPresent extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "an empty string" should "count, and a null should not" in {
    val tables = Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 1, 1)),
          WideInput.nullableStrings("phrase", Array("", "a", ""), Array(true, true, false)),
        ),
        1,
      ),
    )
    run("select id, count(phrase) as present from t group by id", tables) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(2L)),
    )
  }

  "having" should "use the non-null count" in {
    val tables = Map("t" -> measured())
    run(
      "select id, count(v) as present from t group by id having count(v) > 0 order by id",
      tables,
    ) shouldBe List(Vector(Cell.Int32(1), Cell.Int64(1L)))
  }

  "no group" should "count nulls out of one global row" in {
    val tables = Map("t" -> measured())
    run("select count(v) as present, count(*) as rows from t", tables) shouldBe List(
      Vector(Cell.Int64(1L), Cell.Int64(3L)),
    )
    val empty = Map(
      "t" -> DistCollection.ofColumns(
        Vector(WideInput.nullableInts("v", Array.empty[Int], Array.empty[Boolean])),
        1,
      ),
    )
    run("select count(v) as present, count(*) as rows from t", empty) shouldBe List(
      Vector(Cell.Int64(0L), Cell.Int64(0L)),
    )
  }

  "a bool" should "stay refused" in {
    val tables = Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(1)),
          WideInput.bools("flag", Array(true)),
        ),
        1,
      ),
    )
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select id, count(flag) from t group by id", tables)
    }
    failed.getMessage should include("Bool")
  }

  /** Columnar and row. The statement's order is the assertion. */
  private def run(sql: String, tables: Map[String, DistCollection[WideRow]]): List[Vector[Cell]] =
    val columnar = cells(sql, tables, columnar = true)
    val plain = cells(sql, tables, columnar = false)
    columnar shouldBe plain
    columnar

  private def cells(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(result) =>
        val shape = ColumnarPlanner.lower(result.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")

  private def measured(): DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 1, 2)),
        WideInput.nullableInts("v", Array(4, 0, 0), Array(true, false, false)),
      ),
      1,
    )
