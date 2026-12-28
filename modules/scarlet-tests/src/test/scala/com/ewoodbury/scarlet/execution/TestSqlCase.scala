package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.execution.SuiteFixtures.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}
import com.ewoodbury.scarlet.support.Check

/** Searched CASE and a literal IN list, on both paths. */
class TestSqlCase extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "two when arms" should "try the next arm when the first condition is null or false" in {
    val keys = Array(1, 2, 3, 0)
    val present = Array(true, true, true, false)
    val table = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(WideInput.nullableInts("k", keys, present)),
        2,
      ),
    )
    val rows = rowsOf(
      """select case
        |when k = 1 then 'a'
        |when k = 2 then 'b'
        |else 'c'
        |end as arm
        |from t
        |order by k""".stripMargin,
      table,
    )
    rows.map(_.cells) shouldBe Vector(
      Vector(Cell.Utf8("a")),
      Vector(Cell.Utf8("b")),
      Vector(Cell.Utf8("c")),
      Vector(Cell.Utf8("c")),
    )
  }

  "a simple case" should "match the searched form and take else for a null switch" in {
    val keys = Array(1, 2, 3, 0)
    val present = Array(true, true, true, false)
    val table = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(WideInput.nullableInts("k", keys, present)),
        2,
      ),
    )
    val simple = rowsOf(
      """select case k when 1 then 'a' when 2 then 'b' else 'c' end as arm
        |from t order by k""".stripMargin,
      table,
    )
    val searched = rowsOf(
      """select case when k = 1 then 'a' when k = 2 then 'b' else 'c' end as arm
        |from t order by k""".stripMargin,
      table,
    )
    simple.map(_.cells) shouldBe searched.map(_.cells)
    simple.map(_.cells) shouldBe Vector(
      Vector(Cell.Utf8("a")),
      Vector(Cell.Utf8("b")),
      Vector(Cell.Utf8("c")),
      Vector(Cell.Utf8("c")),
    )
    val skipped = rowsOf(
      """select case k when null then 'z' when 1 then 'a' else 'c' end as arm
        |from t order by k""".stripMargin,
      table,
    )
    // A null WHEN value matches nothing, including a null switch, so k = 1 is the only hit.
    skipped.map(_.cells) shouldBe Vector(
      Vector(Cell.Utf8("a")),
      Vector(Cell.Utf8("c")),
      Vector(Cell.Utf8("c")),
      Vector(Cell.Utf8("c")),
    )
  }

  "a conditional sum" should "skip a null condition" in {
    val flags = Vector(Some(1), Some(0), None, Some(1))
    val fold = flags.foldLeft(0L) { (total, flag) =>
      if flag.contains(1) then total + 1L else total
    }
    val summed = value(
      "select sum(case when flag = 1 then 1 else 0 end) from t",
      Map("t" -> flagsOf(flags)),
    )
    summed shouldBe fold
    (fold + 1L) should be > summed
  }

  // The full five-key query 39 stays out.
  "query 39" should "take else when the condition is unknown and keep a null arm" in {
    val rows = rowsOf(
      """select id,
        |case when SearchEngineID = 0 and AdvEngineID = 0 then Referer else '' end
        |from hits order by id""".stripMargin,
      Map("hits" -> hitsOf(clickHits)),
    )
    rows.map(_.cells) shouldBe clickHits.map { hit =>
      Vector(Cell.Int32(hit.id), clickArm(hit))
    }
    armOf(rows, 3) shouldBe Cell.Utf8("")
    armOf(rows, 5) shouldBe Cell.Null
    armOf(rows, 2) shouldBe Cell.Utf8("")
  }

  "query 12" should "sum shipmode cases after joining orders" in {
    val counts = shipCounts(lines, orders)
    pair(counts, "MAIL") shouldBe ((1L, 1L))
    pair(counts, "SHIP") shouldBe ((1L, 0L))
    val rows = rowsOf(
      """select shipmode,
        |sum(case when priority = '1-URGENT' or priority = '2-HIGH' then 1 else 0 end)
        |as high_line_count,
        |sum(case when priority <> '1-URGENT' and priority <> '2-HIGH' then 1 else 0 end)
        |as low_line_count
        |from orders join lineitem on orders.orderkey = lineitem.orderkey
        |where shipmode in ('MAIL', 'SHIP')
        |and receiptdate >= date '1994-01-01'
        |and receiptdate < date '1994-01-01' + interval '1' year
        |group by shipmode
        |order by shipmode""".stripMargin,
      Map("orders" -> ordersOf(orders), "lineitem" -> linesOf(lines)),
    )
    rows.map(_.cells) shouldBe Vector("MAIL", "SHIP").map { mode =>
      val (high, low) = pair(counts, mode)
      Vector(Cell.Utf8(mode), Cell.Int64(high), Cell.Int64(low))
    }
  }

  // The one-branch sum was 40. Brand#23 and Brand#34 add 70 and 15.
  "query 19" should "keep three in-list branches" in {
    val fold = partRevenue(parts)
    fold shouldBe 125L
    val summed = value(
      """select sum(price * (1 - discount)) from lineitem
        |where (brand = 'Brand#12'
        |and container in ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
        |and quantity >= 1 and quantity <= 11
        |and psize >= 1 and psize <= 5
        |and shipmode in ('AIR', 'AIR REG')
        |and shipinstruct = 'DELIVER IN PERSON')
        |or (brand = 'Brand#23'
        |and container in ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
        |and quantity >= 10 and quantity <= 20
        |and psize >= 1 and psize <= 10
        |and shipmode in ('AIR', 'AIR REG')
        |and shipinstruct = 'DELIVER IN PERSON')
        |or (brand = 'Brand#34'
        |and container in ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
        |and quantity >= 20 and quantity <= 30
        |and psize >= 1 and psize <= 15
        |and shipmode in ('AIR', 'AIR REG')
        |and shipinstruct = 'DELIVER IN PERSON')""".stripMargin,
      Map("lineitem" -> partsOf(parts)),
    )
    summed shouldBe fold
  }

  "a null literal" should "not poison the in-list" in {
    val table = Map("tiny" -> tiny())
    value("select count(*) from tiny where id in (1, null)", table) shouldBe 1L
    value("select count(*) from tiny where id = 2 and id in (1, null)", table) shouldBe 0L
    value("select count(*) from tiny where id in (null)", table) shouldBe 0L
    value("select count(*) from tiny where id in (1)", table) shouldBe 1L
    value("select count(*) from tiny where id in (1, 2)", table) shouldBe 2L
    value(
      "select count(*) from names where name in ('a', null)",
      Map("names" -> names()),
    ) shouldBe 1L
  }

  "a searched case" should "name the node it refuses" in {
    val table = Map("tiny" -> tiny())
    // No ELSE: no matching arm yields NULL, as in DuckDB.
    duckPaths("select case when id = 1 then 1 end from tiny order by id", table)
    duckPaths("select case id when 1 then 1 end from tiny order by id", table)
    // Int beside long widens to long (assignment 840), so the mixed-arms case now agrees.
    duckPaths(
      "select case when id = 1 then id else n end from t order by id",
      Map("t" -> mixedArms()),
    )
    named(
      "select case when id = 1 then id else 'x' end from t",
      Map("t" -> mixedArms()),
      "CASE",
    )
  }

  "an in-list" should "name the node it refuses" in {
    val table = Map("tiny" -> tiny())
    named("select count(*) from tiny where id in (1, 'a')", table, "a is not an int")
  }

  "a multi-literal not in" should "match inequality against the list" in {
    val table = Map("tiny" -> tiny())
    value("select count(*) from tiny where id not in (1, 2)", table) shouldBe 2L
    value("select count(*) from tiny where id not in (1, null)", table) shouldBe 0L
  }

  "a single-element not in" should "match inequality" in {
    val table = Map("tiny" -> tiny())
    value("select count(*) from tiny where id not in (1)", table) shouldBe 3L
    value("select count(*) from tiny where id <> 1", table) shouldBe 3L
  }

  private final case class Hit(id: Int, engine: Option[Int], adv: Int, referer: Option[String])

  private val clickHits: Vector[Hit] = Vector(
    Hit(1, Some(0), 0, Some("ref")),
    Hit(2, Some(0), 1, Some("other")),
    Hit(3, None, 0, Some("kept")),
    Hit(4, Some(1), 0, Some("no")),
    Hit(5, Some(0), 0, None),
  )

  private final case class Order(key: Int, priority: Option[String])

  private final case class Line(key: Int, mode: Option[String], receipt: Int)

  private val orders: Vector[Order] = Vector(
    Order(1, Some("1-URGENT")),
    Order(2, Some("5-LOW")),
    Order(3, None),
    Order(4, Some("2-HIGH")),
    Order(5, Some("3-MEDIUM")),
    Order(6, Some("1-URGENT")),
    Order(7, Some("1-URGENT")),
    Order(8, Some("3-MEDIUM")),
  )

  private val lines: Vector[Line] = Vector(
    Line(1, Some("MAIL"), dayOf("1994-06-01")),
    Line(2, Some("MAIL"), dayOf("1994-06-01")),
    Line(3, Some("MAIL"), dayOf("1994-06-01")),
    Line(4, Some("SHIP"), dayOf("1994-06-01")),
    Line(5, Some("SHIP"), dayOf("1995-01-01")),
    Line(6, Some("AIR"), dayOf("1994-06-01")),
    Line(7, None, dayOf("1994-06-01")),
    Line(8, Some("SHIP"), dayOf("1993-12-31")),
    Line(9, Some("MAIL"), dayOf("1994-06-01")),
  )

  private final case class Part(
      price: Long,
      discount: Long,
      brand: String,
      container: Option[String],
      quantity: Long,
      psize: Long,
      shipmode: String,
      instruct: String,
  )

  private val parts: Vector[Part] = Vector(
    Part(30L, 0L, "Brand#12", Some("SM CASE"), 1L, 1L, "AIR", "DELIVER IN PERSON"),
    Part(10L, 0L, "Brand#12", Some("SM BOX"), 11L, 5L, "AIR REG", "DELIVER IN PERSON"),
    Part(100L, 0L, "Brand#12", Some("MED BOX"), 1L, 1L, "AIR", "DELIVER IN PERSON"),
    Part(80L, 0L, "Brand#12", Some("SM PACK"), 12L, 1L, "AIR", "DELIVER IN PERSON"),
    Part(70L, 0L, "Brand#23", Some("MED BAG"), 10L, 1L, "AIR", "DELIVER IN PERSON"),
    Part(7L, 0L, "Brand#12", None, 1L, 1L, "AIR", "DELIVER IN PERSON"),
    Part(20L, 1L, "Brand#12", Some("SM PKG"), 5L, 4L, "AIR", "DELIVER IN PERSON"),
    Part(15L, 0L, "Brand#34", Some("LG CASE"), 20L, 15L, "AIR", "DELIVER IN PERSON"),
    Part(50L, 0L, "Brand#34", Some("LG BOX"), 31L, 1L, "AIR", "DELIVER IN PERSON"),
  )

  private val smallContainers: Vector[String] = Vector("SM CASE", "SM BOX", "SM PACK", "SM PKG")
  private val medContainers: Vector[String] = Vector("MED BAG", "MED BOX", "MED PKG", "MED PACK")
  private val largeContainers: Vector[String] = Vector("LG CASE", "LG BOX", "LG PACK", "LG PKG")
  private val airModes: Vector[String] = Vector("AIR", "AIR REG")

  private def clickArm(hit: Hit): Cell = (hit.engine, hit.adv, hit.referer) match
    case (Some(0), 0, Some(text)) => Cell.Utf8(text)
    case (Some(0), 0, None) => Cell.Null
    case _ => Cell.Utf8("")

  private def shipCounts(rows: Vector[Line], placed: Vector[Order]): Map[String, (Long, Long)] =
    val byKey = placed.map(order => order.key -> order.priority).toMap
    rows.foldLeft(Map.empty[String, (Long, Long)]) { (acc, line) =>
      (line.mode, byKey.get(line.key)) match
        case (Some(mode), Some(priority)) if keptMode(mode) && inYear(line.receipt) =>
          val (high, low) = acc.getOrElse(mode, (0L, 0L))
          acc.updated(mode, (high + arm(urgent(priority)), low + arm(plain(priority))))
        case _ => acc
    }

  private def inYear(day: Int): Boolean =
    day >= dayOf("1994-01-01") && day < dayOf("1995-01-01")

  private def keptMode(mode: String): Boolean =
    Check.same(mode, "MAIL") || Check.same(mode, "SHIP")

  private def urgent(priority: Option[String]): Option[Int] = priority match
    case Some(text) if Check.same(text, "1-URGENT") || Check.same(text, "2-HIGH") => Some(1)
    case Some(_) => Some(0)
    case None => None

  private def plain(priority: Option[String]): Option[Int] = priority match
    case Some(text) if Check.same(text, "1-URGENT") || Check.same(text, "2-HIGH") => Some(0)
    case Some(_) => Some(1)
    case None => None

  private def arm(value: Option[Int]): Long = value.map(_.toLong).getOrElse(0L)

  private def partRevenue(rows: Vector[Part]): Long =
    rows.foldLeft(0L) { (total, part) =>
      if keptPart(part) then total + part.price * (1L - part.discount) else total
    }

  private def keptPart(part: Part): Boolean =
    keptBranch(part, "Brand#12", smallContainers, 1L, 11L, 1L, 5L) ||
      keptBranch(part, "Brand#23", medContainers, 10L, 20L, 1L, 10L) ||
      keptBranch(part, "Brand#34", largeContainers, 20L, 30L, 1L, 15L)

  private def keptBranch(
      part: Part,
      brand: String,
      containers: Vector[String],
      lowQty: Long,
      highQty: Long,
      lowSize: Long,
      highSize: Long,
  ): Boolean =
    Check.same(part.brand, brand) &&
      part.container.exists(name => containers.exists(item => Check.same(item, name))) &&
      part.quantity >= lowQty && part.quantity <= highQty &&
      part.psize >= lowSize && part.psize <= highSize &&
      airModes.exists(item => Check.same(item, part.shipmode)) &&
      Check.same(part.instruct, "DELIVER IN PERSON")

  private def pair(counts: Map[String, (Long, Long)], mode: String): (Long, Long) =
    counts.getOrElse(mode, fail(s"missing $mode"))

  private def armOf(rows: List[Row], id: Int): Cell =
    rows
      .collectFirst {
        case row if Check.same(Check.at(row.cells, 0), Cell.Int32(id)) =>
          Check.at(row.cells, 1)
      }
      .getOrElse(fail(s"missing $id"))

  private def flagsOf(flags: Vector[Option[Int]]): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "flag",
          flags.map(_.getOrElse(0)).toArray,
          flags.map(_.isDefined).toArray,
        ),
      ),
      2,
    )

  private def hitsOf(hits: Vector[Hit]): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", hits.map(_.id).toArray),
        WideInput.nullableInts(
          "SearchEngineID",
          hits.map(_.engine.getOrElse(0)).toArray,
          hits.map(_.engine.isDefined).toArray,
        ),
        WideInput.ints("AdvEngineID", hits.map(_.adv).toArray),
        WideInput.nullableStrings(
          "Referer",
          hits.map(_.referer.getOrElse("")).toArray,
          hits.map(_.referer.isDefined).toArray,
        ),
      ),
      2,
    )

  // One partition. A wide join cannot concatenate string columns with different dictionaries.
  private def ordersOf(rows: Vector[Order]): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("orderkey", rows.map(_.key).toArray),
        WideInput.nullableStrings(
          "priority",
          rows.map(_.priority.getOrElse("")).toArray,
          rows.map(_.priority.isDefined).toArray,
        ),
      ),
      1,
    )

  private def linesOf(rows: Vector[Line]): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("orderkey", rows.map(_.key).toArray),
        WideInput.nullableStrings(
          "shipmode",
          rows.map(_.mode.getOrElse("")).toArray,
          rows.map(_.mode.isDefined).toArray,
        ),
        WideInput.ints("receiptdate", rows.map(_.receipt).toArray),
      ),
      1,
    )

  private def partsOf(rows: Vector[Part]): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.longs("price", rows.map(_.price).toArray),
        WideInput.longs("discount", rows.map(_.discount).toArray),
        WideInput.strings("brand", rows.map(_.brand).toArray),
        WideInput.nullableStrings(
          "container",
          rows.map(_.container.getOrElse("")).toArray,
          rows.map(_.container.isDefined).toArray,
        ),
        WideInput.longs("quantity", rows.map(_.quantity).toArray),
        WideInput.longs("psize", rows.map(_.psize).toArray),
        WideInput.strings("shipmode", rows.map(_.shipmode).toArray),
        WideInput.strings("shipinstruct", rows.map(_.instruct).toArray),
      ),
      2,
    )

  private def names(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableStrings(
          "name",
          Array("a", "b", "c"),
          Array(true, true, false),
        ),
      ),
      2,
    )

  private def mixedArms(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2)),
        WideInput.longs("n", Array(1L, 2L)),
      ),
      2,
    )

  private def value(sql: String, tables: Map[String, Dataset[Row]]): Long =
    val columnar = once(sql, tables, columnar = true)
    val rows = once(sql, tables, columnar = false)
    columnar shouldBe rows
    columnar

  private def once(
      sql: String,
      tables: Map[String, Dataset[Row]],
      columnar: Boolean,
  ): Long =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case QueryResult.Value(Some(result), rows) =>
        val plan = rows.plan
        val shape = PhysicalPlanner.lower(plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        result
      case QueryResult.Value(None, _) => fail(s"expected a value: $sql")
      case QueryResult.Rows(_) => fail(s"expected a value: $sql")

  private def rowsOf(
      sql: String,
      tables: Map[String, Dataset[Row]],
  ): List[Row] =
    val columnar = listed(sql, tables, columnar = true)
    val rows = listed(sql, tables, columnar = false)
    columnar.map(_.cells) shouldBe rows.map(_.cells)
    columnar

  private def listed(
      sql: String,
      tables: Map[String, Dataset[Row]],
      columnar: Boolean,
  ): List[Row] =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) =>
        val shape = PhysicalPlanner.lower(rows.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        rows.collect().toList
      case QueryResult.Value(Some(_), _) => fail(s"expected rows: $sql")

      case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def named(
      sql: String,
      tables: Map[String, Dataset[Row]],
      node: String,
  ): Unit =
    refused(sql, node, tables)
