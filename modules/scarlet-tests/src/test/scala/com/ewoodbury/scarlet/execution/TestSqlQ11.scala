package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * TPC-H 11. Supply cost times available quantity, for Germany, above a fraction of that total. The
 * fraction is a decimal. A France row stays out. The value sort lowers onto ColumnStage.
 */
class TestSqlQ11 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "query 11" should "keep the German parts above the fraction" in {
    val (columnar, plain, shape) = both(sql, tables)
    val expected = List(
      Vector(Cell.Int32(1), Cell.Decimal(18, 2, 100000L)),
      Vector(Cell.Int32(2), Cell.Decimal(18, 2, 50000L)),
    )
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe expected
    shape shouldBe "WideProject(WideSort(WideFilter2(WideGroupList(WideCompute(WideBroadcastJoin(WideBroadcastJoin(Scan,Scan),WideFilter1(Scan)))))))"
  }

  private def both(
      statement: String,
      input: Map[String, DistCollection[WideRow]],
  ): (List[WideRow], List[WideRow], String) =
    def read(columnar: Boolean): (List[WideRow], String) =
      ScarletConf.set(base.copy(columnarExecution = columnar))
      Sql.run(statement, input) match
        case SqlResult.Rows(rows) =>
          val lowered = ColumnarPlanner.lower(rows.plan).map(_.shape).getOrElse("none")
          (rows.collect().toList, lowered)
        case SqlResult.Value(_, _) => fail("expected rows")
    val columnar = read(true)
    val plain = read(false)
    (columnar._1, plain._1, columnar._2)

  private def sql: String =
    """select ps_partkey, sum(ps_supplycost * ps_availqty) as value
      |from partsupp, supplier, nation
      |where ps_suppkey = s_suppkey
      |and s_nationkey = n_nationkey
      |and n_name = 'GERMANY'
      |group by ps_partkey
      |having sum(ps_supplycost * ps_availqty) > (
      |  select sum(ps_supplycost * ps_availqty) * 0.0001
      |  from partsupp, supplier, nation
      |  where ps_suppkey = s_suppkey
      |  and s_nationkey = n_nationkey
      |  and n_name = 'GERMANY')
      |order by value desc""".stripMargin

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "partsupp" -> columns(
        WideInput.ints("ps_partkey", Array(1, 2, 1)),
        WideInput.ints("ps_suppkey", Array(1, 1, 2)),
        WideInput.decimals("ps_supplycost", 15, 2, Array(10000L, 5000L, 10000L)),
        WideInput.ints("ps_availqty", Array(10, 10, 10)),
      ),
      "supplier" -> columns(
        WideInput.ints("s_suppkey", Array(1, 2)),
        WideInput.ints("s_nationkey", Array(1, 2)),
      ),
      "nation" -> columns(
        WideInput.ints("n_nationkey", Array(1, 2)),
        WideInput.strings("n_name", Array("GERMANY", "FRANCE")),
      ),
    )

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 1)
