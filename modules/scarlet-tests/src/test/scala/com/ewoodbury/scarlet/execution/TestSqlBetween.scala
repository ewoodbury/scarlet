package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/** Inclusive `BETWEEN` and the outside `NOT BETWEEN`. A null matches neither side. */
class TestSqlBetween extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "an int between" should "keep both ends" in {
    val table = Map("tiny" -> scan(WideInput.ints("id", Array(0, 1, 2, 3, 4))))
    values("select id from tiny where id between 1 and 3 order by id", table) shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
    val between = count("select count(*) from tiny where id between 1 and 3", table)
    val compared = count("select count(*) from tiny where id >= 1 and id <= 3", table)
    between.result shouldBe 3L
    compared.result shouldBe between.result
    compared.shape shouldBe "WideFilter0(WideFilter0(Scan))"
    between.shape shouldBe compared.shape
  }

  "not between" should "drop both ends" in {
    val table = Map("tiny" -> scan(WideInput.ints("id", Array(0, 1, 2, 3, 4))))
    val expect = List(Vector(Cell.Int32(0)), Vector(Cell.Int32(4)))
    values("select id from tiny where id not between 1 and 3 order by id", table) shouldBe expect
    values("select id from tiny where not (id between 1 and 3) order by id", table) shouldBe expect
    val counted = count("select count(*) from tiny where id not between 1 and 3", table)
    val compared = count("select count(*) from tiny where id < 1 or id > 3", table)
    counted.result shouldBe 2L
    compared.result shouldBe counted.result
    counted.shape shouldBe compared.shape
  }

  "between under and or" should "keep the rows each boolean keeps" in {
    val table = Map("tiny" -> scan(WideInput.ints("id", Array(0, 1, 2, 3, 4))))
    count(
      "select count(*) from tiny where id between 1 and 3 and id <> 2",
      table,
    ).result shouldBe 2L
    count("select count(*) from tiny where id = 0 or id between 2 and 3", table).result shouldBe 3L
  }

  "a long between" should "keep both ends" in {
    val low = 3000000000L
    val mid = 3500000000L
    val high = 4000000000L
    val table = Map(
      "nums" -> scan(WideInput.longs("n", Array(low - 1L, low, mid, high, high + 1L))),
    )
    values(
      "select n from nums where n between 3000000000 and 4000000000 order by n",
      table,
    ) shouldBe List(Vector(Cell.Int64(low)), Vector(Cell.Int64(mid)), Vector(Cell.Int64(high)))
    values(
      "select n from nums where n not between 3000000000 and 4000000000 order by n",
      table,
    ) shouldBe List(Vector(Cell.Int64(low - 1L)), Vector(Cell.Int64(high + 1L)))
  }

  "a string between" should "keep both ends" in {
    val table = Map(
      "books" -> scan(WideInput.strings("title", Array("a", "b", "h", "m", "z"))),
    )
    values(
      "select title from books where title between 'b' and 'm' order by title",
      table,
    ) shouldBe List(Vector(Cell.Utf8("b")), Vector(Cell.Utf8("h")), Vector(Cell.Utf8("m")))
    values(
      "select title from books where title not between 'b' and 'm' order by title",
      table,
    ) shouldBe List(Vector(Cell.Utf8("a")), Vector(Cell.Utf8("z")))
  }

  "a date between" should "keep both days" in {
    val earlier = day("1995-03-14")
    val start = day("1995-03-15")
    val end = day("1995-03-16")
    val later = day("1995-03-17")
    val table = Map(
      "lineitem" -> scan(WideInput.ints("shipdate", Array(earlier, start, end, later))),
    )
    values(
      """select shipdate from lineitem
        |where shipdate between date '1995-03-15' and date '1995-03-16'
        |order by shipdate""".stripMargin,
      table,
    ) shouldBe List(Vector(Cell.Int32(start)), Vector(Cell.Int32(end)))
    values(
      """select shipdate from lineitem
        |where shipdate not between date '1995-03-15' and date '1995-03-16'
        |order by shipdate""".stripMargin,
      table,
    ) shouldBe List(Vector(Cell.Int32(earlier)), Vector(Cell.Int32(later)))
  }

  "a long date between" should "use midnight seconds" in {
    val start = day("1995-03-15").toLong * 86400L
    val end = day("1995-03-16").toLong * 86400L
    val table = Map(
      "lineitem" -> scan(WideInput.longs("shipdate", Array(start - 1L, start, end, end + 1L))),
    )
    val between = count(
      """select count(*) from lineitem
        |where shipdate between date '1995-03-15' and date '1995-03-16'""".stripMargin,
      table,
    )
    val compared = count(
      """select count(*) from lineitem
        |where shipdate >= date '1995-03-15'
        |and shipdate <= date '1995-03-16'""".stripMargin,
      table,
    )
    between.result shouldBe 2L
    compared.result shouldBe between.result
    between.shape shouldBe compared.shape
    count(
      """select count(*) from lineitem
        |where shipdate not between date '1995-03-15' and date '1995-03-16'""".stripMargin,
      table,
    ).result shouldBe 2L
  }

  "a null column" should "match neither side" in {
    val table = Map(
      "tiny" -> scan(
        WideInput.nullableInts("id", Array(0, 0, 2, 5), Array(true, false, true, true)),
      ),
    )
    count("select count(*) from tiny where id between 1 and 3", table).result shouldBe 1L
    count("select count(*) from tiny where id not between 1 and 3", table).result shouldBe 2L
    values("select id from tiny where id between 1 and 3", table) shouldBe List(
      Vector(Cell.Int32(2)),
    )
    values(
      "select id from tiny where id not between 1 and 3 order by id",
      table,
    ) shouldBe List(Vector(Cell.Int32(0)), Vector(Cell.Int32(5)))
  }

  "arithmetic bounds" should "keep both ends when a bound is not a plain literal" in {
    val table = Map(
      "tiny" -> scan(WideInput.ints("id", Array(0, 1, 2, 3, 4))),
      "span" -> scan(
        WideInput.ints("id", Array(0, 1, 2, 5)),
        WideInput.ints("lo", Array(0, 0, 1, 1)),
        WideInput.ints("hi", Array(2, 1, 4, 3)),
      ),
    )
    values(
      "select id from tiny where id between 1 + 1 and 2 * 2 order by id",
      table,
    ) shouldBe List(Vector(Cell.Int32(2)), Vector(Cell.Int32(3)), Vector(Cell.Int32(4)))
    values(
      "select id from span where id between lo + 1 and hi - 1 order by id",
      table,
    ) shouldBe List(Vector(Cell.Int32(2)))
  }

  "an int beside a decimal" should "use the decimal scale" in {
    val prices = Map(
      "prices" -> scan(
        WideInput.nullableDecimals(
          "price",
          4,
          2,
          Array(50L, 0L, 100L, 250L, 300L),
          Array(true, false, true, true, true),
        ),
      ),
    )
    values(
      "select price from prices where price between 1 and 3 order by price",
      prices,
    ) shouldBe List(
      Vector(Cell.Decimal(4, 2, 100L)),
      Vector(Cell.Decimal(4, 2, 250L)),
      Vector(Cell.Decimal(4, 2, 300L)),
    )
    val ids = Map("tiny" -> scan(WideInput.ints("id", Array(0, 1, 2, 3))))
    values(
      "select id from tiny where id between 1 and 2.5 order by id",
      ids,
    ) shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)))
    values(
      "select id from tiny where id between 1.5 and 2.5 order by id",
      ids,
    ) shouldBe List(Vector(Cell.Int32(2)))
  }

  "a null bound" should "match neither side" in {
    val table = Map(
      "tiny" -> scan(
        WideInput.nullableInts("id", Array(1, 0, 2, 4), Array(true, false, true, true)),
      ),
    )
    values("select id from tiny where id between null and 3 order by id", table) shouldBe Nil
    values("select id from tiny where id between 1 and null order by id", table) shouldBe Nil
    values("select id from tiny where null between id and 5 order by id", table) shouldBe Nil
    values(
      "select id from tiny where id not between 2 and null order by id",
      table,
    ) shouldBe List(Vector(Cell.Int32(1)))
    values(
      "select id from tiny where id not between null and 2 order by id",
      table,
    ) shouldBe List(Vector(Cell.Int32(4)))
    values(
      "select id from tiny where id > 3 or id between 1 and null order by id",
      table,
    ) shouldBe List(Vector(Cell.Int32(4)))
    values(
      """select id, case when id between 1 and null then 1 else 0 end as hit
        |from tiny order by id""".stripMargin,
      table,
    ) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(0)),
      Vector(Cell.Int32(2), Cell.Int32(0)),
      Vector(Cell.Int32(4), Cell.Int32(0)),
      Vector(Cell.Null, Cell.Int32(0)),
    )
    values(
      """select id, case when id not between 2 and null then 1 else 0 end as hit
        |from tiny order by id""".stripMargin,
      table,
    ) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(1)),
      Vector(Cell.Int32(2), Cell.Int32(0)),
      Vector(Cell.Int32(4), Cell.Int32(0)),
      Vector(Cell.Null, Cell.Int32(0)),
    )
  }

  "a refused between" should "name the node" in {
    refused("select count(*) from tiny where id between (select max(n) from other) and 3")
    refused("select count(*) from tiny where id between 1 and (select max(n) from other)")
    refused("select count(*) from tiny where id between 1 and date '1995-03-15'")
    refused("select count(*) from tiny where id between 1 and 'a'")
    val books = Map("books" -> scan(WideInput.strings("title", Array("a", "m"))))
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        "select count(*) from books where title between 'a' and date '1995-03-15'",
        books,
      )
    }
    thrown.getMessage should include("Between")
  }

  private final case class Counted(result: Long, shape: String)

  private def values(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
  ): List[Vector[Cell]] =
    val columnar = listed(sql, tables, columnar = true)
    val rows = listed(sql, tables, columnar = false)
    columnar shouldBe rows
    columnar

  private def listed(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(rows) =>
        val shape = ColumnarPlanner.lower(rows.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        rows.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")

  private def count(sql: String, tables: Map[String, DistCollection[WideRow]]): Counted =
    val columnar = once(sql, tables, columnar = true)
    val rows = once(sql, tables, columnar = false)
    columnar.result shouldBe rows.result
    columnar

  private def once(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): Counted =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Value(result, plan) =>
        val shape = ColumnarPlanner.lower(plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        Counted(result, shape)
      case SqlResult.Rows(_) => fail(s"expected a value: $sql")

  private def refused(sql: String): Unit =
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(sql, Map("tiny" -> scan(WideInput.ints("id", Array(0, 1, 2, 3, 4)))))
    }
    thrown.getMessage should include("Between")

  private def scan(columns: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(columns.toVector, 2)

  private def day(text: String): Int =
    DateRule.parseDay(text) match
      case Some(value) => value
      case None => fail(s"$text is not a date")
