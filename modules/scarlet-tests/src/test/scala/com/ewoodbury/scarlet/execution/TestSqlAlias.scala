package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/** A table alias is the qualifier. Two copies of one table keep their own columns. */
class TestSqlAlias extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "an alias" should "name the input in the join" in {
    val sql =
      """select l1.suppkey, l1.orderkey, orders.cust
        |from lineitem l1
        |join orders on l1.orderkey = orders.orderkey
        |order by l1.suppkey""".stripMargin
    run(sql, lines) shouldBe List(
      Vector(Cell.Int32(10), Cell.Int32(1), Cell.Int32(7)),
      Vector(Cell.Int32(11), Cell.Int32(1), Cell.Int32(7)),
    )
  }

  "two copies" should "keep each side's column" in {
    val sql =
      """select n1.name as home, n2.name as away
        |from nation n1
        |join nation n2 on n1.nationkey = n2.regionkey
        |order by home, away""".stripMargin
    run(sql, nations) shouldBe List(Vector(Cell.Utf8("FRANCE"), Cell.Utf8("EUROPE")))
  }

  "a comma join" should "keep each aliased copy" in {
    val sql =
      """select n1.name as home, n2.name as away
        |from nation n1, nation n2
        |where n1.nationkey = n2.regionkey
        |order by home, away""".stripMargin
    run(sql, nations) shouldBe List(Vector(Cell.Utf8("FRANCE"), Cell.Utf8("EUROPE")))
  }

  "exists" should "use the alias on each copy" in {
    val sql =
      """select l1.orderkey, l1.suppkey
        |from lineitem l1
        |where exists (
        |  select * from lineitem l2
        |  where l2.orderkey = l1.orderkey and l2.suppkey <> l1.suppkey
        |)
        |order by l1.suppkey""".stripMargin
    run(sql, lines) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(10)),
      Vector(Cell.Int32(1), Cell.Int32(11)),
    )
  }

  "the stored name" should "not qualify an aliased input" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select part.partkey from part p", parts)
    }
    failed.getMessage should include("not in the table")
  }

  "an unqualified tie" should "name the join" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        """select name from nation n1
          |join nation n2 on n1.nationkey = n2.regionkey""".stripMargin,
        nations,
      )
    }
    failed.getMessage should include("both sides")
  }

  "a column list" should "stay unsupported" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select p.partkey from part p (partkey)", parts)
    }
    failed.getMessage should include("Alias")
  }

  /** Columnar and row. The statement's order is the assertion. */
  private def run(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
  ): List[Vector[Cell]] =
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

  private def lines: Map[String, DistCollection[WideRow]] =
    Map(
      "lineitem" -> columns(
        WideInput.ints("orderkey", Array(1, 1, 2)),
        WideInput.ints("suppkey", Array(10, 11, 20)),
      ),
      "orders" -> columns(
        WideInput.ints("orderkey", Array(1, 3)),
        WideInput.ints("cust", Array(7, 8)),
      ),
    )

  private def nations: Map[String, DistCollection[WideRow]] =
    Map(
      "nation" -> columns(
        WideInput.ints("nationkey", Array(1, 2)),
        WideInput.ints("regionkey", Array(10, 1)),
        WideInput.strings("name", Array("FRANCE", "EUROPE")),
      ),
    )

  private def parts: Map[String, DistCollection[WideRow]] =
    Map("part" -> columns(WideInput.ints("partkey", Array(1, 2))))

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 1)
