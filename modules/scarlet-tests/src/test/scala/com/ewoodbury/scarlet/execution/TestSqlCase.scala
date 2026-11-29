package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}
import com.ewoodbury.scarlet.support.Check

/** Searched CASE and a literal IN list, on both paths. */
class TestSqlCase extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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
  "query 39" should "keep a null condition null" in {
    val rows = rowsOf(
      """select id,
        |case when SearchEngineID = 0 and AdvEngineID = 0 then Referer else '' end
        |from hits order by id""".stripMargin,
      Map("hits" -> hitsOf(clickHits)),
    )
    rows.map(_.cells) shouldBe clickHits.map { hit =>
      Vector(Cell.Int32(hit.id), clickArm(hit))
    }
    armOf(rows, 3) shouldBe Cell.Null
    armOf(rows, 5) shouldBe Cell.Null
    armOf(rows, 2) shouldBe Cell.Utf8("")
  }

  "query 12" should "sum the two case arms by shipmode" in {
    val counts = shipCounts(ships)
    pair(counts, "MAIL") shouldBe ((1L, 1L))
    pair(counts, "SHIP") shouldBe ((1L, 1L))
    val rows = rowsOf(
      """select shipmode,
        |sum(case when priority = '1-URGENT' or priority = '2-HIGH' then 1 else 0 end)
        |as high_line_count,
        |sum(case when priority <> '1-URGENT' and priority <> '2-HIGH' then 1 else 0 end)
        |as low_line_count
        |from lineitem
        |where shipmode in ('MAIL', 'SHIP')
        |group by shipmode
        |order by shipmode""".stripMargin,
      Map("lineitem" -> shipsOf(ships)),
    )
    rows.map(_.cells) shouldBe Vector("MAIL", "SHIP").map { mode =>
      val (high, low) = pair(counts, mode)
      Vector(Cell.Utf8(mode), Cell.Int64(high), Cell.Int64(low))
    }
  }

  "query 19" should "keep one in-list branch" in {
    val fold = partRevenue(parts)
    fold shouldBe 40L
    val summed = value(
      """select sum(price * (1 - discount)) from lineitem
        |where brand = 'Brand#12'
        |and container in ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
        |and quantity >= 1 and quantity <= 11
        |and psize >= 1 and psize <= 5
        |and shipmode in ('AIR', 'AIR REG')
        |and shipinstruct = 'DELIVER IN PERSON'""".stripMargin,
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
    named(
      "select case when id = 1 then 1 when id = 2 then 0 else 0 end from tiny",
      table,
      "CaseExpression",
    )
    named("select case when id = 1 then 1 end from tiny", table, "CaseExpression")
    named("select case id when 1 then 1 else 0 end from tiny", table, "CaseExpression")
    named(
      "select case when id = 1 then id else n end from t",
      Map("t" -> mixedArms()),
      "CaseExpression",
    )
  }

  "an in-list" should "name the node it refuses" in {
    val table = Map("tiny" -> tiny())
    named("select count(*) from tiny where id in (select id from tiny)", table, "InExpression")
    named("select count(*) from tiny where id not in (1)", table, "InExpression")
    named("select count(*) from tiny where id in (1, 'a')", table, "StringValue")
  }

  private final case class Hit(id: Int, engine: Option[Int], adv: Int, referer: Option[String])

  private val clickHits: Vector[Hit] = Vector(
    Hit(1, Some(0), 0, Some("ref")),
    Hit(2, Some(0), 1, Some("other")),
    Hit(3, None, 0, Some("kept")),
    Hit(4, Some(1), 0, Some("no")),
    Hit(5, Some(0), 0, None),
  )

  private final case class Ship(mode: Option[String], priority: Option[String])

  private val ships: Vector[Ship] = Vector(
    Ship(Some("MAIL"), Some("1-URGENT")),
    Ship(Some("MAIL"), Some("5-LOW")),
    Ship(Some("MAIL"), None),
    Ship(Some("SHIP"), Some("2-HIGH")),
    Ship(Some("SHIP"), Some("3-MEDIUM")),
    Ship(Some("AIR"), Some("1-URGENT")),
    Ship(None, Some("1-URGENT")),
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
  )

  private val smallContainers: Vector[String] = Vector("SM CASE", "SM BOX", "SM PACK", "SM PKG")
  private val airModes: Vector[String] = Vector("AIR", "AIR REG")

  private def clickArm(hit: Hit): Cell = (hit.engine, hit.adv, hit.referer) match
    case (Some(0), 0, Some(text)) => Cell.Utf8(text)
    case (Some(0), 0, None) => Cell.Null
    case (None, _, _) => Cell.Null
    case _ => Cell.Utf8("")

  private def shipCounts(rows: Vector[Ship]): Map[String, (Long, Long)] =
    rows.foldLeft(Map.empty[String, (Long, Long)]) { (acc, ship) =>
      ship.mode match
        case Some(mode) if keptMode(mode) =>
          val (high, low) = acc.getOrElse(mode, (0L, 0L))
          acc.updated(mode, (high + arm(urgent(ship.priority)), low + arm(plain(ship.priority))))
        case _ => acc
    }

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
    Check.same(part.brand, "Brand#12") &&
      part.container.exists(name => smallContainers.exists(item => Check.same(item, name))) &&
      part.quantity >= 1L && part.quantity <= 11L &&
      part.psize >= 1L && part.psize <= 5L &&
      airModes.exists(item => Check.same(item, part.shipmode)) &&
      Check.same(part.instruct, "DELIVER IN PERSON")

  private def pair(counts: Map[String, (Long, Long)], mode: String): (Long, Long) =
    counts.getOrElse(mode, fail(s"missing $mode"))

  private def armOf(rows: List[WideRow], id: Int): Cell =
    rows
      .collectFirst {
        case row if Check.same(Check.at(row.cells, 0), Cell.Int32(id)) =>
          Check.at(row.cells, 1)
      }
      .getOrElse(fail(s"missing $id"))

  private def flagsOf(flags: Vector[Option[Int]]): DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.nullableInts(
          "flag",
          flags.map(_.getOrElse(0)).toArray,
          flags.map(_.isDefined).toArray,
        ),
      ),
      2,
    )

  private def hitsOf(hits: Vector[Hit]): DistCollection[WideRow] =
    DistCollection.ofColumns(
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

  private def shipsOf(rows: Vector[Ship]): DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.nullableStrings(
          "shipmode",
          rows.map(_.mode.getOrElse("")).toArray,
          rows.map(_.mode.isDefined).toArray,
        ),
        WideInput.nullableStrings(
          "priority",
          rows.map(_.priority.getOrElse("")).toArray,
          rows.map(_.priority.isDefined).toArray,
        ),
      ),
      2,
    )

  private def partsOf(rows: Vector[Part]): DistCollection[WideRow] =
    DistCollection.ofColumns(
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

  private def tiny(): DistCollection[WideRow] =
    DistCollection.ofColumns(Vector(WideInput.ints("id", Array(1, 2, 3, 4))), 2)

  private def names(): DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.nullableStrings(
          "name",
          Array("a", "b", "c"),
          Array(true, true, false),
        ),
      ),
      2,
    )

  private def mixedArms(): DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2)),
        WideInput.longs("n", Array(1L, 2L)),
      ),
      2,
    )

  private def value(sql: String, tables: Map[String, DistCollection[WideRow]]): Long =
    val columnar = once(sql, tables, columnar = true)
    val rows = once(sql, tables, columnar = false)
    columnar shouldBe rows
    columnar

  private def once(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): Long =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Value(result, plan) =>
        val shape = ColumnarPlanner.lower(plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        result
      case SqlResult.Rows(_) => fail(s"expected a value: $sql")

  private def rowsOf(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
  ): List[WideRow] =
    val columnar = listed(sql, tables, columnar = true)
    val rows = listed(sql, tables, columnar = false)
    columnar.map(_.cells) shouldBe rows.map(_.cells)
    columnar

  private def listed(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): List[WideRow] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(rows) =>
        val shape = ColumnarPlanner.lower(rows.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        rows.collect().toList
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")

  private def named(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      node: String,
  ): Unit =
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(sql, tables)
    }
    thrown.getMessage should include(node)
