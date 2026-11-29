package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * Published text that the converter already accepts.
 *
 * The walk still uses a smaller statement where the generated slice cannot show the published
 * threshold or offset. These rows are the published shape on a handful of values.
 */
class TestOfficialClick extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "query 7" should "take the min and max date" in {
    val sql = "select min(EventDate), max(EventDate) from hits"
    val tables = Map(
      "hits" -> columns(
        WideInput.ints("EventDate", Array(15888, 15887, 15890)),
      ),
    )
    same(sql, tables) shouldBe List(Vector(Cell.Int32(15887), Cell.Int32(15890)))
  }

  "query 23" should "filter, order, and limit a star" in {
    val sql = "select * from hits where URL like '%google%' order by EventTime limit 10"
    val tables = Map(
      "hits" -> columns(
        WideInput.strings("URL", Array("https://google.com/a", "other", "google")),
        WideInput.longs("EventTime", Array(20L, 5L, 10L)),
      ),
    )
    same(sql, tables) shouldBe List(
      Vector(Cell.Utf8("google"), Cell.Int64(10L)),
      Vector(Cell.Utf8("https://google.com/a"), Cell.Int64(20L)),
    )
  }

  "query 29" should "sum ninety added widths" in {
    val sums = (0 until 90).map(n => s"sum(ResolutionWidth + $n)").mkString(", ")
    val sql = s"select $sums from hits"
    val tables = Map("hits" -> columns(WideInput.ints("ResolutionWidth", Array(1, 2))))
    val row = same(sql, tables)
    row.size shouldBe 1
    val cells = row.lift(0).getOrElse(fail("missing row"))
    cells.size shouldBe 90
    cells.lift(0) shouldBe Some(Cell.Int64(3L))
    cells.lift(11) shouldBe Some(Cell.Int64(25L))
    cells.lift(89) shouldBe Some(Cell.Int64(181L))
  }

  "query 12" should "keep a line only when ship, commit, and receipt are in order" in {
    val sql =
      """select shipmode,
        |sum(case when priority = '1-URGENT' or priority = '2-HIGH'
        |then 1 else 0 end) as high_line_count,
        |sum(case when priority <> '1-URGENT' and priority <> '2-HIGH'
        |then 1 else 0 end) as low_line_count
        |from orders join lineitem on orders.orderkey = lineitem.orderkey
        |where shipmode in ('MAIL', 'SHIP')
        |and shipdate < commitdate
        |and commitdate < receiptdate
        |and receiptdate >= date '1994-01-01'
        |and receiptdate < date '1994-01-01' + interval '1' year
        |group by shipmode
        |order by shipmode""".stripMargin
    val ship = 8917
    val commit = 8918
    val receipt = 8919
    val tables = Map(
      "orders" -> columns(
        WideInput.ints("orderkey", Array(1, 2, 3)),
        WideInput.strings("priority", Array("1-URGENT", "3-MEDIUM", "1-URGENT")),
      ),
      "lineitem" -> columns(
        WideInput.ints("orderkey", Array(1, 2, 3)),
        WideInput.strings("shipmode", Array("MAIL", "SHIP", "MAIL")),
        WideInput.ints("shipdate", Array(ship, ship, ship)),
        WideInput.ints("commitdate", Array(commit, commit, receipt)),
        WideInput.ints("receiptdate", Array(receipt, receipt, commit)),
      ),
    )
    same(sql, tables) shouldBe List(
      Vector(Cell.Utf8("MAIL"), Cell.Int64(1L), Cell.Int64(0L)),
      Vector(Cell.Utf8("SHIP"), Cell.Int64(0L), Cell.Int64(1L)),
    )
  }

  "query 35" should "group four client expressions" in {
    val sql =
      """select ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3, count(*) as c
        |from hits
        |group by ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3
        |order by c desc""".stripMargin
    val tables = Map("hits" -> columns(WideInput.longs("ClientIP", Array(10L, 10L, 20L))))
    same(sql, tables) shouldBe List(
      Vector(Cell.Int64(10L), Cell.Int64(9L), Cell.Int64(8L), Cell.Int64(7L), Cell.Int64(2L)),
      Vector(Cell.Int64(20L), Cell.Int64(19L), Cell.Int64(18L), Cell.Int64(17L), Cell.Int64(1L)),
    )
  }

  "query 13" should "rank customers by how many orders they placed" in {
    val sql =
      """select c_count, count(*) as custdist
        |from (
        |  select c_custkey, count(o_orderkey) as c_count
        |  from customer left outer join orders on c_custkey = o_custkey
        |  and o_comment not like '%special%requests%'
        |  group by c_custkey
        |) as c_orders (c_custkey, c_count)
        |group by c_count
        |order by custdist desc, c_count desc""".stripMargin
    val tables = Map(
      "customer" -> columns(WideInput.ints("c_custkey", Array(1, 2, 3, 4, 5, 6, 7))),
      "orders" -> columns(
        WideInput.ints("o_orderkey", Array(10, 11, 12, 13, 14, 15, 16, 17, 18)),
        WideInput.ints("o_custkey", Array(1, 1, 1, 2, 3, 3, 4, 6, 7)),
        WideInput.nullableStrings(
          "o_comment",
          Array(
            "ok",
            "special requests",
            "hello",
            "special requests only",
            "fine",
            "also",
            "gone",
            "ok",
            "ship",
          ),
          Array(true, true, true, true, true, true, false, true, true),
        ),
      ),
    )
    same(sql, tables) shouldBe List(
      Vector(Cell.Int64(0L), Cell.Int64(3L)),
      Vector(Cell.Int64(2L), Cell.Int64(2L)),
      Vector(Cell.Int64(1L), Cell.Int64(2L)),
    )
  }

  /** Both paths. The statement's order is the assertion. */
  private def same(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
  ): List[Vector[Cell]] =
    val columnar = run(sql, tables, columnar = true)
    val plain = run(sql, tables, columnar = false)
    columnar shouldBe plain
    columnar

  private def run(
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

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 1)
