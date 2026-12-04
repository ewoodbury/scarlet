package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/** TPC-H 2 joins supplier before partsupp, then compares the European minimum. */
class TestSqlQ2 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "query 2" should "keep the European minimum brass part" in {
    val (columnar, shape) = cells(columnar = true)
    val (plain, _) = cells(columnar = false)
    columnar shouldBe plain
    columnar shouldBe List(
      Vector(Cell.Decimal(15, 2, 10000L), Cell.Utf8("FRANCE"), Cell.Utf8("A"), Cell.Int32(1)),
    )
    shape should include("WideSort")
  }

  private def cells(columnar: Boolean): (List[Vector[Cell]], String) =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(result) =>
        val lowered = ColumnarPlanner.lower(result.plan).map(_.shape).getOrElse("none")
        (result.collect().toList.map(_.cells), lowered)
      case SqlResult.Value(_, _) => fail("expected rows")

  private def sql: String =
    """select s_acctbal, n_name, s_name, p_partkey
      |from part, supplier, partsupp, nation, region
      |where p_partkey = ps_partkey
      |and s_suppkey = ps_suppkey
      |and p_size = 15
      |and p_type like '%BRASS'
      |and s_nationkey = n_nationkey
      |and n_regionkey = r_regionkey
      |and r_name = 'EUROPE'
      |and ps_supplycost = (
      |  select min(ps_supplycost)
      |  from partsupp, supplier, nation, region
      |  where p_partkey = ps_partkey
      |  and s_suppkey = ps_suppkey
      |  and s_nationkey = n_nationkey
      |  and n_regionkey = r_regionkey
      |  and r_name = 'EUROPE'
      |)
      |order by s_acctbal desc, n_name, s_name, p_partkey""".stripMargin

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "part" -> columns(
        WideInput.ints("p_partkey", Array(1, 2, 3)),
        WideInput.ints("p_size", Array(15, 15, 20)),
        WideInput.strings("p_type", Array("XBRASS", "TIN", "YBRASS")),
      ),
      "supplier" -> columns(
        WideInput.ints("s_suppkey", Array(10, 11, 12)),
        WideInput.ints("s_nationkey", Array(1, 1, 2)),
        WideInput.strings("s_name", Array("A", "B", "C")),
        WideInput.decimals("s_acctbal", 15, 2, Array(10000L, 5000L, 8000L)),
      ),
      "partsupp" -> columns(
        WideInput.ints("ps_partkey", Array(1, 1, 1, 2)),
        WideInput.ints("ps_suppkey", Array(10, 11, 12, 10)),
        WideInput.ints("ps_supplycost", Array(5, 9, 4, 1)),
      ),
      "nation" -> columns(
        WideInput.ints("n_nationkey", Array(1, 2)),
        WideInput.ints("n_regionkey", Array(10, 20)),
        WideInput.strings("n_name", Array("FRANCE", "CHINA")),
      ),
      "region" -> columns(
        WideInput.ints("r_regionkey", Array(10, 20)),
        WideInput.strings("r_name", Array("EUROPE", "ASIA")),
      ),
    )

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 1)
