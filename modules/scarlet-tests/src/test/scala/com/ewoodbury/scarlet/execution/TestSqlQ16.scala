package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * TPC-H 16 counts distinct suppliers of parts that survive the brand, type, and size filters. A
 * complaining supplier stays out. The comma join connects partsupp to part.
 */
class TestSqlQ16 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "query 16" should "count suppliers that are not complained about" in {
    val columnar = cells(columnar = true)
    val plain = cells(columnar = false)
    columnar shouldBe plain
    columnar shouldBe List(
      Vector(Cell.Utf8("Brand#12"), Cell.Utf8("LARGE BRUSHED"), Cell.Int32(3), Cell.Int64(3L)),
      Vector(Cell.Utf8("Brand#23"), Cell.Utf8("SMALL ANODIZED"), Cell.Int32(9), Cell.Int64(2L)),
    )
  }

  private def cells(columnar: Boolean): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(result) => result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail("expected rows")

  private def sql: String =
    """select p_brand, p_type, p_size, count(distinct ps_suppkey) as supplier_cnt
      |from partsupp, part
      |where p_partkey = ps_partkey
      |and p_brand <> 'Brand#45'
      |and p_type not like 'MEDIUM POLISHED%'
      |and p_size in (49, 14, 23, 45, 19, 3, 36, 9)
      |and ps_suppkey not in (
      |  select s_suppkey from supplier
      |  where s_comment like '%Customer%Complaints%'
      |)
      |group by p_brand, p_type, p_size
      |order by supplier_cnt desc, p_brand, p_type, p_size""".stripMargin

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "part" -> columns(
        WideInput.ints("p_partkey", Array(1, 2, 3, 4, 5)),
        WideInput.strings(
          "p_brand",
          Array("Brand#12", "Brand#45", "Brand#12", "Brand#12", "Brand#23"),
        ),
        WideInput.strings(
          "p_type",
          Array(
            "LARGE BRUSHED",
            "LARGE BRUSHED",
            "MEDIUM POLISHED TIN",
            "LARGE BRUSHED",
            "SMALL ANODIZED",
          ),
        ),
        WideInput.ints("p_size", Array(3, 3, 3, 8, 9)),
      ),
      "partsupp" -> columns(
        WideInput.ints("ps_partkey", Array(1, 1, 1, 1, 5, 5, 2, 3, 4)),
        WideInput.ints("ps_suppkey", Array(10, 11, 12, 13, 10, 11, 10, 10, 10)),
      ),
      "supplier" -> columns(
        WideInput.ints("s_suppkey", Array(10, 11, 12, 13)),
        WideInput.strings(
          "s_comment",
          Array("quiet", "quiet", "quiet", "Customer Complaints"),
        ),
      ),
    )

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 1)
