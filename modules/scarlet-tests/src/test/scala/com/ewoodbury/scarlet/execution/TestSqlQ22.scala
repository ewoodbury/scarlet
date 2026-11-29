package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * TPC-H 22. Country codes from the phone, above the average positive balance of those codes, with
 * no orders. A zero balance stays out of the average. A code outside the list stays out. The one
 * buyer of code 13 stays out.
 */
class TestSqlQ22 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "query 22" should "count the country above the average" in {
    val (columnar, plain, shape) = both(sql, tables)
    val expected = List(
      Vector(Cell.Utf8("13"), Cell.Int64(1L), Cell.Decimal(18, 2, 10000L)),
    )
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe expected
    shape should not be "none"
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
    """select cntrycode, count(*) as numcust, sum(c_acctbal) as totacctbal
      |from (
      |  select substring(c_phone from 1 for 2) as cntrycode, c_acctbal
      |  from customer
      |  where substring(c_phone from 1 for 2) in
      |    ('13', '31', '23', '29', '30', '18', '17')
      |  and c_acctbal > (
      |    select avg(c_acctbal) from customer
      |    where c_acctbal > 0.00
      |    and substring(c_phone from 1 for 2) in
      |      ('13', '31', '23', '29', '30', '18', '17'))
      |  and not exists (
      |    select * from orders where o_custkey = c_custkey)
      |) as custsale
      |group by cntrycode
      |order by cntrycode""".stripMargin

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "customer" -> columns(
        WideInput.ints("c_custkey", Array(1, 2, 3, 4, 5)),
        WideInput.strings(
          "c_phone",
          Array("13-100", "31-050", "13-010", "13-000", "99-080"),
        ),
        WideInput.decimals("c_acctbal", 15, 2, Array(10000L, 5000L, 1000L, 0L, 8000L)),
      ),
      "orders" -> columns(
        WideInput.ints("o_orderkey", Array(10)),
        WideInput.ints("o_custkey", Array(3)),
      ),
    )

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 2)
