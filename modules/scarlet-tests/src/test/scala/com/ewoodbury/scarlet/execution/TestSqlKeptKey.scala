package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * An inner join drops the right key and keeps the left one. TPC-H 21 still names the right key.
 */
class TestSqlKeptKey extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "a dropped right key" should "read the surviving left key" in {
    run(aliased, pair) shouldBe List(
      Vector(Cell.Int32(10), Cell.Utf8("A")),
      Vector(Cell.Int32(11), Cell.Utf8("B")),
    )
  }

  "the same key name" should "read the left column" in {
    run(sameName, named) shouldBe List(
      Vector(Cell.Int32(1), Cell.Utf8("A")),
      Vector(Cell.Int32(2), Cell.Utf8("B")),
    )
  }

  "a left join" should "still hide the right key" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = cells(outer, named, columnar = false)
    }
    failed.getMessage should include("not in the table")
  }

  "query 21" should "count suppliers who are the only late line" in {
    run(query21, waiting) shouldBe List(
      Vector(Cell.Utf8("B"), Cell.Int64(2L)),
      Vector(Cell.Utf8("A"), Cell.Int64(1L)),
    )
  }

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
      case SqlResult.Rows(result) => result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")

  private def aliased: String =
    """select l1.l_suppkey, s_name
      |from supplier, lineitem l1
      |where s_suppkey = l1.l_suppkey
      |order by s_suppkey""".stripMargin

  private def sameName: String =
    """select r.id, l.name
      |from a l, b r
      |where l.id = r.id
      |order by r.id""".stripMargin

  private def outer: String =
    """select r.id
      |from a l
      |left join b r on l.id = r.id""".stripMargin

  private def query21: String =
    """select s_name, count(*) as numwait
      |from supplier, lineitem l1, orders, nation
      |where s_suppkey = l1.l_suppkey
      |and o_orderkey = l1.l_orderkey
      |and o_orderstatus = 'F'
      |and l1.l_receiptdate > l1.l_commitdate
      |and exists (
      |  select * from lineitem l2
      |  where l2.l_orderkey = l1.l_orderkey
      |  and l2.l_suppkey <> l1.l_suppkey
      |)
      |and not exists (
      |  select * from lineitem l3
      |  where l3.l_orderkey = l1.l_orderkey
      |  and l3.l_suppkey <> l1.l_suppkey
      |  and l3.l_receiptdate > l3.l_commitdate
      |)
      |and s_nationkey = n_nationkey
      |and n_name = 'SAUDI ARABIA'
      |group by s_name
      |order by numwait desc, s_name""".stripMargin

  private def pair: Map[String, DistCollection[WideRow]] =
    Map(
      "supplier" -> columns(
        WideInput.ints("s_suppkey", Array(10, 11)),
        WideInput.strings("s_name", Array("A", "B")),
      ),
      "lineitem" -> columns(
        WideInput.ints("l_suppkey", Array(10, 11)),
      ),
    )

  private def named: Map[String, DistCollection[WideRow]] =
    Map(
      "a" -> columns(
        WideInput.ints("id", Array(1, 2)),
        WideInput.strings("name", Array("A", "B")),
      ),
      "b" -> columns(
        WideInput.ints("id", Array(1, 2)),
        WideInput.ints("extra", Array(8, 9)),
      ),
    )

  private def waiting: Map[String, DistCollection[WideRow]] =
    Map(
      "supplier" -> columns(
        WideInput.ints("s_suppkey", Array(10, 11, 12)),
        WideInput.strings("s_name", Array("A", "B", "C")),
        WideInput.ints("s_nationkey", Array(1, 1, 2)),
      ),
      "lineitem" -> columns(
        WideInput.ints("l_orderkey", Array(100, 100, 200, 200, 400, 400, 600, 600, 500, 500)),
        WideInput.ints("l_suppkey", Array(10, 11, 10, 11, 11, 10, 11, 10, 12, 10)),
        WideInput.ints("l_receiptdate", Array(5, 1, 9, 8, 4, 1, 6, 1, 7, 1)),
        WideInput.ints("l_commitdate", Array(1, 2, 1, 1, 1, 3, 1, 4, 1, 4)),
      ),
      "orders" -> columns(
        WideInput.ints("o_orderkey", Array(100, 200, 400, 600, 500, 300)),
        WideInput.strings("o_orderstatus", Array("F", "F", "F", "F", "F", "O")),
      ),
      "nation" -> columns(
        WideInput.ints("n_nationkey", Array(1, 2)),
        WideInput.strings("n_name", Array("SAUDI ARABIA", "FRANCE")),
      ),
    )

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 1)
