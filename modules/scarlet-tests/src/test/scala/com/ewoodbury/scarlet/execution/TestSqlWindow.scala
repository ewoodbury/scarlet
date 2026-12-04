package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * SQL ranking and running-aggregate windows lower onto ColumnStage. Results match optimize off,
 * the row path, and a small DuckDB oracle. Explicit ROWS frames and RANGE frames without a literal
 * offset work for sum, count, and avg. lag, lead, first_value, and last_value lower on the same
 * node. IGNORE NULLS on lag, lead, first_value, and last_value skips null source rows. A frame on
 * a ranking function or on lag or lead, a RANGE offset, a non-literal offset, a named window,
 * IGNORE NULLS on another function, and other window functions still name the node.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlWindow extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultShufflePartitions = 2,
    spillEnabled = false,
    sqlRel = true,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(base)

  override def afterEach(): Unit =
    ScarletConf.set(original)
    ()

  "row_number" should "number rows in the window order" in {
    val sql =
      "select k, row_number() over (order by k, q) as rn from sales order by k, rn"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(1)),
      Vector(Cell.Int32(1), Cell.Int64(2)),
      Vector(Cell.Int32(2), Cell.Int64(3)),
      Vector(Cell.Int32(2), Cell.Int64(4)),
      Vector(Cell.Int32(3), Cell.Int64(5)),
    )
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "rank and dense_rank" should "share a number on a tie" in {
    val sql =
      """select k,
        |  rank() over (order by k) as rk,
        |  dense_rank() over (order by k) as dk
        |from sales
        |order by k, rk""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(1), Cell.Int64(1)),
      Vector(Cell.Int32(1), Cell.Int64(1), Cell.Int64(1)),
      Vector(Cell.Int32(2), Cell.Int64(3), Cell.Int64(2)),
      Vector(Cell.Int32(2), Cell.Int64(3), Cell.Int64(2)),
      Vector(Cell.Int32(3), Cell.Int64(5), Cell.Int64(3)),
    )
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a partitioned window" should "restart numbering in each group" in {
    val sql =
      """select grp, k, row_number() over (partition by grp order by k) as rn
        |from grouped
        |order by grp, k""".stripMargin
    val expected = List(
      Vector(Cell.Utf8("a"), Cell.Int32(1), Cell.Int64(1)),
      Vector(Cell.Utf8("a"), Cell.Int32(2), Cell.Int64(2)),
      Vector(Cell.Utf8("a"), Cell.Int32(3), Cell.Int64(3)),
      Vector(Cell.Utf8("b"), Cell.Int32(1), Cell.Int64(1)),
      Vector(Cell.Utf8("b"), Cell.Int32(2), Cell.Int64(2)),
    )
    val (columnar, shape) = rows(sql, grouped, optimize = true)
    val (plain, _) = rows(sql, grouped, optimize = false)
    val (rowPath, _) = rows(sql, grouped, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, grouped, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a descending window" should "order the ranks from the high key" in {
    val sql =
      "select k, row_number() over (order by k desc, q) as rn from sales order by k desc, q, rn"
    val (columnar, _) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    columnar.headOption shouldBe Some(Vector(Cell.Int32(3), Cell.Int64(1)))
  }

  "a window over nulls" should "treat a null partition key as one group and order nulls last" in {
    val sql =
      """select grp, k, row_number() over (partition by grp order by k) as rn
        |from nullable""".stripMargin
    val expected = List(
      Vector(Cell.Utf8("a"), Cell.Int32(1), Cell.Int64(1)),
      Vector(Cell.Utf8("a"), Cell.Int32(2), Cell.Int64(2)),
      Vector(Cell.Utf8("b"), Cell.Null, Cell.Int64(1)),
      Vector(Cell.Null, Cell.Int32(1), Cell.Int64(1)),
    )
    val (columnar, _) = rows(sql, nullable, optimize = true)
    val (plain, _) = rows(sql, nullable, optimize = false)
    val (rowPath, _) = rows(sql, nullable, optimize = true, columnar = false)
    // Window output order is partition keys ascending, then order keys, with nulls last.
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
  }

  "a window on a split scan" should "see every partition" in {
    val sql =
      "select k, row_number() over (order by k) as rn from split_ids order by k, rn"
    val (columnar, shape) = rows(sql, split, optimize = true)
    val (plain, _) = rows(sql, split, optimize = false)
    val (rowPath, _) = rows(sql, split, optimize = true, columnar = false)
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(1)),
      Vector(Cell.Int32(2), Cell.Int64(2)),
      Vector(Cell.Int32(3), Cell.Int64(3)),
      Vector(Cell.Int32(4), Cell.Int64(4)),
    )
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, split, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a limited window" should "keep the first ranks after the window" in {
    val sql =
      "select k, row_number() over (order by k, q) as rn from sales order by k, q, rn limit 2"
    val (columnar, _) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(1)),
      Vector(Cell.Int32(1), Cell.Int64(2)),
    )
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
  }

  "a frame on a ranking window" should "name the node" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        "select k, row_number() over (order by k rows between unbounded preceding and current row) as rn from sales",
        sales,
      )
    }
    thrown.getMessage should include("AnalyticExpression")
  }

  "a named window" should "use the named partition, order, and frame" in {
    val sql =
      """select k, q,
        |  row_number() over w as rn,
        |  sum(q) over w as total
        |from sales
        |window w as (partition by k order by q)
        |order by k, q""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int64(1), Cell.Int64(1)),
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(2), Cell.Int64(11)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Int64(1), Cell.Int64(4)),
      Vector(Cell.Int32(2), Cell.Int32(5), Cell.Int64(2), Cell.Int64(9)),
      Vector(Cell.Int32(3), Cell.Int32(7), Cell.Int64(1), Cell.Int64(7)),
    )
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a named window with a ROWS frame" should "honor the named bounds" in {
    val sql =
      """select k, q, sum(q) over w as total
        |from sales
        |window w as (order by k, q rows between 1 preceding and current row)
        |order by k, q""".stripMargin
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "an unknown named window" should "name the node" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select k, row_number() over w as rn from sales", sales)
    }
    thrown.getMessage should include("AnalyticExpression")
  }

  "a named window with extra clauses" should "name the node" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        "select k, row_number() over (w order by q) as rn from sales window w as (partition by k)",
        sales,
      )
    }
    thrown.getMessage should include("Encountered unexpected token")
  }

  "rank without order" should "name the node" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select k, rank() over () as rk from sales", sales)
    }
    thrown.getMessage should include("AnalyticExpression")
  }

  "a running sum" should "include peers with the same order key" in {
    val sql =
      "select k, sum(q) over (order by k) as total from sales order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(11)),
      Vector(Cell.Int32(1), Cell.Int64(11)),
      Vector(Cell.Int32(2), Cell.Int64(20)),
      Vector(Cell.Int32(2), Cell.Int64(20)),
      Vector(Cell.Int32(3), Cell.Int64(27)),
    )
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a partition sum" should "repeat the group total on every row" in {
    val sql =
      "select grp, k, sum(k) over (partition by grp) as total from grouped order by grp, k"
    val expected = List(
      Vector(Cell.Utf8("a"), Cell.Int32(1), Cell.Int64(6)),
      Vector(Cell.Utf8("a"), Cell.Int32(2), Cell.Int64(6)),
      Vector(Cell.Utf8("a"), Cell.Int32(3), Cell.Int64(6)),
      Vector(Cell.Utf8("b"), Cell.Int32(1), Cell.Int64(3)),
      Vector(Cell.Utf8("b"), Cell.Int32(2), Cell.Int64(3)),
    )
    val (columnar, shape) = rows(sql, grouped, optimize = true)
    val (plain, _) = rows(sql, grouped, optimize = false)
    val (rowPath, _) = rows(sql, grouped, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, grouped, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a running count and avg" should "skip nulls in the measure and keep peer ties" in {
    val sql =
      """select k,
        |  count(*) over (order by k) as n,
        |  count(q) over (order by k) as present,
        |  avg(q) over (order by k) as mean
        |from nullable_measures
        |order by k""".stripMargin
    val (columnar, shape) = rows(sql, nullableMeasures, optimize = true)
    val (plain, _) = rows(sql, nullableMeasures, optimize = false)
    val (rowPath, _) = rows(sql, nullableMeasures, optimize = true, columnar = false)
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nullableMeasures, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a decimal running sum and avg" should "keep the source scale on the sum" in {
    val sql =
      """select k, sum(price) over (order by k) as total, avg(price) over (order by k) as mean
        |from prices
        |order by k""".stripMargin
    val (columnar, shape) = rows(sql, prices, optimize = true)
    val (plain, _) = rows(sql, prices, optimize = false)
    val (rowPath, _) = rows(sql, prices, optimize = true, columnar = false)
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, prices, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "an explicit RANGE frame" should "match the default running sum" in {
    val sql =
      """select k, sum(q) over (order by k range between unbounded preceding and current row) as total
        |from sales
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(11)),
      Vector(Cell.Int32(1), Cell.Int64(11)),
      Vector(Cell.Int32(2), Cell.Int64(20)),
      Vector(Cell.Int32(2), Cell.Int64(20)),
      Vector(Cell.Int32(3), Cell.Int64(27)),
    )
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a ROWS running sum" should "not include later peers" in {
    val sql =
      """select k, q, sum(q) over (order by k rows between unbounded preceding and current row) as total
        |from sales
        |order by k, q""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int64(11)),
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(10)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Int64(15)),
      Vector(Cell.Int32(2), Cell.Int32(5), Cell.Int64(20)),
      Vector(Cell.Int32(3), Cell.Int32(7), Cell.Int64(27)),
    )
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a ROWS offset" should "sum the last N rows in the partition" in {
    val sql =
      """select k, q, sum(q) over (order by k rows between 1 preceding and current row) as total
        |from sales
        |order by k, q""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int64(11)),
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(10)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Int64(5)),
      Vector(Cell.Int32(2), Cell.Int32(5), Cell.Int64(9)),
      Vector(Cell.Int32(3), Cell.Int32(7), Cell.Int64(12)),
    )
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a partitioned ROWS offset" should "restart in each group" in {
    val sql =
      """select grp, k, sum(k) over (partition by grp order by k rows between 1 preceding and current row) as total
        |from grouped
        |order by grp, k""".stripMargin
    val expected = List(
      Vector(Cell.Utf8("a"), Cell.Int32(1), Cell.Int64(1)),
      Vector(Cell.Utf8("a"), Cell.Int32(2), Cell.Int64(3)),
      Vector(Cell.Utf8("a"), Cell.Int32(3), Cell.Int64(5)),
      Vector(Cell.Utf8("b"), Cell.Int32(1), Cell.Int64(1)),
      Vector(Cell.Utf8("b"), Cell.Int32(2), Cell.Int64(3)),
    )
    val (columnar, shape) = rows(sql, grouped, optimize = true)
    val (plain, _) = rows(sql, grouped, optimize = false)
    val (rowPath, _) = rows(sql, grouped, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, grouped, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a RANGE current-row frame" should "sum only the peer group" in {
    val sql =
      """select k, sum(q) over (order by k range between current row and current row) as total
        |from sales
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(11)),
      Vector(Cell.Int32(1), Cell.Int64(11)),
      Vector(Cell.Int32(2), Cell.Int64(9)),
      Vector(Cell.Int32(2), Cell.Int64(9)),
      Vector(Cell.Int32(3), Cell.Int64(7)),
    )
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a RANGE frame through the end of the partition" should "include later peers" in {
    val sql =
      """select k, sum(q) over (order by k range between current row and unbounded following) as total
        |from sales
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(27)),
      Vector(Cell.Int32(1), Cell.Int64(27)),
      Vector(Cell.Int32(2), Cell.Int64(16)),
      Vector(Cell.Int32(2), Cell.Int64(16)),
      Vector(Cell.Int32(3), Cell.Int64(7)),
    )
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a whole-partition ROWS frame" should "repeat the total after an order" in {
    val sql =
      """select k, sum(q) over (order by k rows between unbounded preceding and unbounded following) as total
        |from sales
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(27)),
      Vector(Cell.Int32(1), Cell.Int64(27)),
      Vector(Cell.Int32(2), Cell.Int64(27)),
      Vector(Cell.Int32(2), Cell.Int64(27)),
      Vector(Cell.Int32(3), Cell.Int64(27)),
    )
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "an empty ROWS frame" should "return a null sum and a zero count" in {
    val sql =
      """select k,
        |  sum(q) over (order by k rows between 100 following and 200 following) as total,
        |  count(*) over (order by k rows between 100 following and 200 following) as n
        |from sales
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Null, Cell.Int64(0)),
      Vector(Cell.Int32(1), Cell.Null, Cell.Int64(0)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Int64(0)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Int64(0)),
      Vector(Cell.Int32(3), Cell.Null, Cell.Int64(0)),
    )
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a RANGE offset" should "include peers within a value distance of the order key" in {
    val sql =
      """select k, q, sum(q) over (order by k range between 1 preceding and current row) as total
        |from sales
        |order by k, q""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int64(11)),
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(11)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Int64(20)),
      Vector(Cell.Int32(2), Cell.Int32(5), Cell.Int64(20)),
      Vector(Cell.Int32(3), Cell.Int32(7), Cell.Int64(16)),
    )
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a RANGE offset through later keys" should "include following peers in the value window" in {
    val sql =
      """select k, q, sum(q) over (order by k range between current row and 1 following) as total
        |from sales
        |order by k, q""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int64(20)),
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(20)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Int64(16)),
      Vector(Cell.Int32(2), Cell.Int32(5), Cell.Int64(16)),
      Vector(Cell.Int32(3), Cell.Int32(7), Cell.Int64(7)),
    )
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a descending RANGE offset" should "measure distance toward the previous key" in {
    val sql =
      """select k, q, sum(q) over (order by k desc range between 1 preceding and current row) as total
        |from sales
        |order by k desc, q""".stripMargin
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a decimal RANGE offset" should "use a value distance on the decimal key" in {
    val sql =
      """select k, price, sum(price) over (order by price range between 1 preceding and current row) as total
        |from prices
        |order by price, k""".stripMargin
    val (columnar, shape) = rows(sql, prices, optimize = true)
    val (plain, _) = rows(sql, prices, optimize = false)
    val (rowPath, _) = rows(sql, prices, optimize = true, columnar = false)
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, prices, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "first_value over a RANGE offset" should "pick the first row in the value window" in {
    val sql =
      """select k, q,
        |  first_value(q) over (order by k range between 1 preceding and current row) as first
        |from sales
        |order by k, q""".stripMargin
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a RANGE offset on two keys" should "name the node" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        "select k, sum(q) over (order by k, q range between 1 preceding and current row) as total from sales",
        sales,
      )
    }
    thrown.getMessage should include("AnalyticExpression")
  }

  "a RANGE offset on a string key" should "name the node" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        "select grp, sum(k) over (order by grp range between 1 preceding and current row) as total from grouped",
        grouped,
      )
    }
    thrown.getMessage should include("AnalyticExpression")
  }

  "lag and lead" should "read the adjacent row in the window order" in {
    val sql =
      """select k, q,
        |  lag(q) over (order by k, q) as prev,
        |  lead(q) over (order by k, q) as next
        |from sales
        |order by k, q""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(1), Cell.Null, Cell.Int32(10)),
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(1), Cell.Int32(4)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Int32(10), Cell.Int32(5)),
      Vector(Cell.Int32(2), Cell.Int32(5), Cell.Int32(4), Cell.Int32(7)),
      Vector(Cell.Int32(3), Cell.Int32(7), Cell.Int32(5), Cell.Null),
    )
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "lag with an offset and a default" should "fill a row before the partition" in {
    val sql =
      """select k, q, lag(q, 2, 0) over (order by k, q) as prev
        |from sales
        |order by k, q""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(0)),
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(0)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Int32(1)),
      Vector(Cell.Int32(2), Cell.Int32(5), Cell.Int32(10)),
      Vector(Cell.Int32(3), Cell.Int32(7), Cell.Int32(4)),
    )
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "a partitioned lag" should "restart in each group" in {
    val sql =
      """select grp, k, lag(k) over (partition by grp order by k) as prev
        |from grouped
        |order by grp, k""".stripMargin
    val expected = List(
      Vector(Cell.Utf8("a"), Cell.Int32(1), Cell.Null),
      Vector(Cell.Utf8("a"), Cell.Int32(2), Cell.Int32(1)),
      Vector(Cell.Utf8("a"), Cell.Int32(3), Cell.Int32(2)),
      Vector(Cell.Utf8("b"), Cell.Int32(1), Cell.Null),
      Vector(Cell.Utf8("b"), Cell.Int32(2), Cell.Int32(1)),
    )
    val (columnar, shape) = rows(sql, grouped, optimize = true)
    val (plain, _) = rows(sql, grouped, optimize = false)
    val (rowPath, _) = rows(sql, grouped, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, grouped, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "first_value and last_value" should "follow the default frame" in {
    val sql =
      """select k, q,
        |  first_value(q) over (order by k, q) as first,
        |  last_value(q) over (order by k, q) as last
        |from sales
        |order by k, q""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(1), Cell.Int32(1)),
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(1), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Int32(1), Cell.Int32(4)),
      Vector(Cell.Int32(2), Cell.Int32(5), Cell.Int32(1), Cell.Int32(5)),
      Vector(Cell.Int32(3), Cell.Int32(7), Cell.Int32(1), Cell.Int32(7)),
    )
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "last_value over the whole partition" should "repeat the last row" in {
    val sql =
      """select k, q,
        |  last_value(q) over (order by k, q rows between unbounded preceding and unbounded following) as last
        |from sales
        |order by k, q""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(7)),
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(7)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Int32(7)),
      Vector(Cell.Int32(2), Cell.Int32(5), Cell.Int32(7)),
      Vector(Cell.Int32(3), Cell.Int32(7), Cell.Int32(7)),
    )
    val (columnar, shape) = rows(sql, sales, optimize = true)
    val (plain, _) = rows(sql, sales, optimize = false)
    val (rowPath, _) = rows(sql, sales, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, sales, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "lag of a nullable measure" should "keep a null from the source row" in {
    val sql =
      """select k, q, lag(q) over (order by k) as prev
        |from nullable_measures
        |order by k, q""".stripMargin
    val (columnar, shape) = rows(sql, nullableMeasures, optimize = true)
    val (plain, _) = rows(sql, nullableMeasures, optimize = false)
    val (rowPath, _) = rows(sql, nullableMeasures, optimize = true, columnar = false)
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nullableMeasures, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "lag ignore nulls" should "skip null source rows toward the offset" in {
    val sql =
      """select k, q, lag(q ignore nulls) over (order by k, q) as prev
        |from nullable_measures
        |order by k, q""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Null),
      Vector(Cell.Int32(1), Cell.Null, Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Int32(10)),
      Vector(Cell.Int32(3), Cell.Null, Cell.Int32(4)),
    )
    val (columnar, shape) = rows(sql, nullableMeasures, optimize = true)
    val (plain, _) = rows(sql, nullableMeasures, optimize = false)
    val (rowPath, _) = rows(sql, nullableMeasures, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nullableMeasures, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "lead ignore nulls" should "skip null source rows toward the offset" in {
    val sql =
      """select k, q, lead(q ignore nulls) over (order by k, q) as next
        |from nullable_measures
        |order by k, q""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(4)),
      Vector(Cell.Int32(1), Cell.Null, Cell.Int32(4)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Null),
      Vector(Cell.Int32(3), Cell.Null, Cell.Null),
    )
    val (columnar, shape) = rows(sql, nullableMeasures, optimize = true)
    val (plain, _) = rows(sql, nullableMeasures, optimize = false)
    val (rowPath, _) = rows(sql, nullableMeasures, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nullableMeasures, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "first_value and last_value ignore nulls" should "pick the first and last present value in the frame" in {
    val sql =
      """select k, q,
        |  first_value(q ignore nulls) over (
        |    order by k, q rows between unbounded preceding and unbounded following
        |  ) as first,
        |  last_value(q ignore nulls) over (
        |    order by k, q rows between unbounded preceding and unbounded following
        |  ) as last
        |from nullable_measures
        |order by k, q""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(10), Cell.Int32(4)),
      Vector(Cell.Int32(1), Cell.Null, Cell.Int32(10), Cell.Int32(4)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Int32(10), Cell.Int32(4)),
      Vector(Cell.Int32(3), Cell.Null, Cell.Int32(10), Cell.Int32(4)),
    )
    val (columnar, shape) = rows(sql, nullableMeasures, optimize = true)
    val (plain, _) = rows(sql, nullableMeasures, optimize = false)
    val (rowPath, _) = rows(sql, nullableMeasures, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nullableMeasures, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "last_value ignore nulls on the default frame" should "skip a trailing null" in {
    val sql =
      """select k, q, last_value(q ignore nulls) over (order by k, q) as last
        |from nullable_measures
        |order by k, q""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(10)),
      Vector(Cell.Int32(1), Cell.Null, Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Int32(4)),
      Vector(Cell.Int32(3), Cell.Null, Cell.Int32(4)),
    )
    val (columnar, shape) = rows(sql, nullableMeasures, optimize = true)
    val (plain, _) = rows(sql, nullableMeasures, optimize = false)
    val (rowPath, _) = rows(sql, nullableMeasures, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, nullableMeasures, Set.empty)) shouldBe true
    shape should include("WideWindow")
  }

  "ignore nulls on sum" should "name the node" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select k, sum(q ignore nulls) over (order by k) as total from sales", sales)
    }
    thrown.getMessage should include("AnalyticExpression")
  }

  "a frame on lag" should "name the node" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        "select k, lag(q) over (order by k rows between unbounded preceding and current row) as prev from sales",
        sales,
      )
    }
    thrown.getMessage should include("AnalyticExpression")
  }

  "a non-literal lag offset" should "name the node" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select k, lag(q, k) over (order by k) as prev from sales", sales)
    }
    thrown.getMessage should include("AnalyticExpression")
  }

  private def rows(
      sql: String,
      input: Map[String, DistCollection[WideRow]],
      optimize: Boolean,
      columnar: Boolean = true,
  ): (List[Vector[Cell]], String) =
    ScarletConf.set(base.copy(optimize = optimize, columnarExecution = columnar))
    Sql.run(sql, input) match
      case SqlResult.Rows(result) =>
        val lowered = ColumnarPlanner.lower(result.plan).map(_.shape).getOrElse("none")
        (result.collect().toList.map(_.cells), lowered)
      case SqlResult.Value(_, _) => fail("expected rows")

  private def sameRows(left: List[Vector[Cell]], right: List[Vector[Cell]]): Boolean =
    left.sizeCompare(right) == 0 && left.zip(right).forall((a, b) => sameRow(a, b))

  private def sameRow(left: Vector[Cell], right: Vector[Cell]): Boolean =
    left.sizeCompare(right) == 0 && left.zip(right).forall((a, b) => sameCell(a, b))

  private def sameCell(left: Cell, right: Cell): Boolean = (left, right) match
    case (Cell.Null, Cell.Null) => true
    case (Cell.Utf8(a), Cell.Utf8(b)) => a == b
    case _ =>
      (numeric(left), numeric(right)) match
        case (Some(a), Some(b)) => a.compareTo(b) == 0
        case _ => left == right

  private def numeric(cell: Cell): Option[java.math.BigDecimal] = cell match
    case Cell.Int32(value) => Some(java.math.BigDecimal.valueOf(value.toLong))
    case Cell.Int64(value) => Some(java.math.BigDecimal.valueOf(value))
    case Cell.Float64(value) => Some(java.math.BigDecimal.valueOf(value))
    case Cell.Float32(value) => Some(java.math.BigDecimal.valueOf(value.toDouble))
    case Cell.Decimal(_, scale, unscaled) => Some(java.math.BigDecimal.valueOf(unscaled, scale))
    case _ => None

  private def sales: Map[String, DistCollection[WideRow]] =
    Map(
      "sales" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 1, 2, 2, 3)),
          WideInput.ints("q", Array(10, 1, 4, 5, 7)),
        ),
        1,
      ),
    )

  private def grouped: Map[String, DistCollection[WideRow]] =
    Map(
      "grouped" -> DistCollection.ofColumns(
        Vector(
          WideInput.strings("grp", Array("a", "a", "a", "b", "b")),
          WideInput.ints("k", Array(1, 2, 3, 1, 2)),
        ),
        1,
      ),
    )

  private def nullable: Map[String, DistCollection[WideRow]] =
    Map(
      "nullable" -> DistCollection.ofColumns(
        Vector(
          WideInput.nullableStrings(
            "grp",
            Array("a", "a", "", "b"),
            Array(true, true, false, true),
          ),
          WideInput.nullableInts("k", Array(2, 1, 1, 0), Array(true, true, true, false)),
        ),
        1,
      ),
    )

  private def split: Map[String, DistCollection[WideRow]] =
    Map(
      "split_ids" -> DistCollection.ofColumns(
        Vector(WideInput.ints("k", Array(4, 1, 3, 2))),
        2,
      ),
    )

  private def nullableMeasures: Map[String, DistCollection[WideRow]] =
    Map(
      "nullable_measures" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 1, 2, 3)),
          WideInput.nullableInts("q", Array(10, 0, 4, 0), Array(true, false, true, false)),
        ),
        1,
      ),
    )

  private def prices: Map[String, DistCollection[WideRow]] =
    Map(
      "prices" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 1, 2)),
          WideInput.decimals("price", 12, 2, Array(150L, 250L, 200L)),
        ),
        1,
      ),
    )
