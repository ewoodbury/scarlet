package com.ewoodbury.scarlet.execution

import java.sql.{DriverManager, ResultSet}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * 739: a filtered top-N over a wide row uses the bounded heap when the limit is only a moderate
 * fraction of the survivors. A narrow row keeps the quarter-of-input rule. Order matches DuckDB
 * with nulls last, which is the order Scarlet already uses in both directions.
 */
class TestFilteredTopN739 extends AnyFlatSpec with Matchers with SqlBatch:

  private val Rows = 30
  private val Pads = 8

  override def beforeEach(): Unit =
    super.beforeEach()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  "a filtered top-N" should "heap-select a wide moderate limit and match DuckDB" in {
    val tables = wide(nullAt = None)
    val sql =
      """SELECT *
        |FROM hits
        |WHERE url LIKE '%go%'
        |ORDER BY eventTime, id
        |LIMIT 6""".stripMargin
    val (rows, heaps) = once(sql, tables)
    heaps shouldBe 1
    rows.size shouldBe 6
    ids(rows) shouldBe Vector(20L, 10L, 0L, 24L, 14L, 4L)
    ids(rows) shouldBe duckIds(
      tables,
      "SELECT id FROM hits WHERE url LIKE '%go%' ORDER BY eventTime, id LIMIT 6",
    )
    rows.foreach { row =>
      row.cells.size shouldBe 3 + Pads
    }
    padsFollow(rows)
    val explained = Sql.explain(sql, tables)
    explained should include("plan:")
    explained should include("path: columnar")
    explained should include("WideSort")
    explained should include("WideLimit")
  }

  it should "keep a narrow moderate limit on the full sort" in {
    val tables = narrow(nullAt = None)
    val sql =
      """SELECT id, eventTime, url
        |FROM hits
        |WHERE url LIKE '%go%'
        |ORDER BY eventTime, id
        |LIMIT 6""".stripMargin
    val (rows, heaps) = once(sql, tables)
    heaps shouldBe 0
    ids(rows) shouldBe Vector(20L, 10L, 0L, 24L, 14L, 4L)
    ids(rows) shouldBe duckIds(
      tables,
      "SELECT id FROM hits WHERE url LIKE '%go%' ORDER BY eventTime, id LIMIT 6",
    )
  }

  it should "full-sort a wide limit that already covers every survivor" in {
    val tables = wide(nullAt = None)
    val sql =
      """SELECT *
        |FROM hits
        |WHERE url LIKE '%go%'
        |ORDER BY eventTime, id
        |LIMIT 40""".stripMargin
    val (rows, heaps) = once(sql, tables)
    heaps shouldBe 0
    rows.size shouldBe 15
    ids(rows) shouldBe duckIds(
      tables,
      "SELECT id FROM hits WHERE url LIKE '%go%' ORDER BY eventTime, id",
    )
  }

  it should "keep ties, null keys, offset, and an empty filter" in {
    val tied = wide(nullAt = Some(4))
    val asc =
      """SELECT id
        |FROM hits
        |WHERE url LIKE '%go%'
        |ORDER BY eventTime, id
        |LIMIT 6""".stripMargin
    ids(run(asc, tied)) shouldBe Vector(20L, 10L, 0L, 24L, 14L, 28L)
    ids(run(asc, tied)) shouldBe duckIds(
      tied,
      """SELECT id FROM hits WHERE url LIKE '%go%'
        |ORDER BY eventTime NULLS LAST, id LIMIT 6""".stripMargin,
    )
    val desc =
      """SELECT id
        |FROM hits
        |WHERE url LIKE '%go%'
        |ORDER BY eventTime DESC, id
        |LIMIT 4""".stripMargin
    ids(run(desc, tied)) shouldBe duckIds(
      tied,
      """SELECT id FROM hits WHERE url LIKE '%go%'
        |ORDER BY eventTime DESC NULLS LAST, id LIMIT 4""".stripMargin,
    )
    val offset =
      """SELECT id
        |FROM hits
        |WHERE url LIKE '%go%'
        |ORDER BY eventTime, id
        |LIMIT 2 OFFSET 1""".stripMargin
    ids(run(offset, tied)) shouldBe Vector(10L, 0L)
    val text =
      """SELECT id
        |FROM hits
        |WHERE url LIKE '%go%'
        |ORDER BY url, id
        |LIMIT 3""".stripMargin
    ids(run(text, tied)) shouldBe duckIds(
      tied,
      "SELECT id FROM hits WHERE url LIKE '%go%' ORDER BY url, id LIMIT 3",
    )
    val none =
      """SELECT id
        |FROM hits
        |WHERE url LIKE '%missing%'
        |ORDER BY eventTime
        |LIMIT 6""".stripMargin
    run(none, tied) shouldBe List.empty[Row]
    val zero =
      """SELECT id FROM hits WHERE url LIKE '%go%' ORDER BY eventTime LIMIT 0""".stripMargin
    run(zero, tied) shouldBe List.empty[Row]
    val short = shortHits()
    val (kept, heaps) = once(
      """SELECT *
        |FROM hits
        |WHERE url LIKE '%go%'
        |ORDER BY eventTime
        |LIMIT 1""".stripMargin,
      short,
    )
    heaps shouldBe 1
    ids(kept) shouldBe Vector(0L)
    val tieOnly =
      """SELECT id FROM hits WHERE url LIKE '%go%' ORDER BY eventTime LIMIT 2""".stripMargin
    val tieRows = ids(run(tieOnly, short))
    tieRows shouldBe Vector(0L, 2L)
    tieRows.toSet shouldBe duckIds(
      short,
      "SELECT id FROM hits WHERE url LIKE '%go%' ORDER BY eventTime LIMIT 2",
    ).toSet
  }

  /** One execution. `both` would run the same wide plan twice and count two heaps. */
  private def once(
      statement: String,
      tables: Map[String, Dataset[Row]],
  ): (List[Row], Int) =
    ColumnSort.resetHeapRunsForTest()
    val rows = run(statement, tables)
    (rows, ColumnSort.heapRunsForTest)

  private def run(statement: String, tables: Map[String, Dataset[Row]]): List[Row] =
    Sql.run(statement, tables) match
      case QueryResult.Rows(rows) => rows.collect().toList
      case QueryResult.Value(Some(_), _) => fail("expected rows")
      case QueryResult.Value(None, _) => fail("expected a scalar value")

  /** `id` is the first selected column. The scan still carries the pad columns into the sort. */
  private def wide(nullAt: Option[Int]): Map[String, Dataset[Row]] =
    val event = Array.tabulate(Rows)(i => (i * 5L + 3L) % 17L)
    val present = Array.fill(Rows)(true)
    nullAt match
      case Some(at) => present(at) = false
      case None => ()
    val url = Array.tabulate(Rows)(i => if i % 2 == 0 then s"google-$i" else s"other-$i")
    val pads = (0 until Pads).toVector.map { pad =>
      WideInput.ints(s"pad$pad", Array.tabulate(Rows)(i => i + pad))
    }
    Map(
      "hits" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array.tabulate(Rows)(identity)),
          WideInput.nullableTimestamps("eventTime", event, present),
          WideInput.strings("url", url),
        ) ++ pads,
        2,
      ),
    )

  /**
   * Same rows as [[wide]], without the pad columns, so the quarter-of-input rule still applies.
   */
  private def narrow(nullAt: Option[Int]): Map[String, Dataset[Row]] =
    val event = Array.tabulate(Rows)(i => (i * 5L + 3L) % 17L)
    val present = Array.fill(Rows)(true)
    nullAt match
      case Some(at) => present(at) = false
      case None => ()
    val url = Array.tabulate(Rows)(i => if i % 2 == 0 then s"google-$i" else s"other-$i")
    Map(
      "hits" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array.tabulate(Rows)(identity)),
          WideInput.nullableTimestamps("eventTime", event, present),
          WideInput.strings("url", url),
        ),
        2,
      ),
    )

  /** Three wide rows, one batch. Two share a sort key so the tie keeps input order. */
  private def shortHits(): Map[String, Dataset[Row]] =
    val pads = (0 until Pads).toVector.map { pad =>
      WideInput.ints(s"pad$pad", Array(pad, 1 + pad, 2 + pad))
    }
    Map(
      "hits" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(0, 1, 2)),
          WideInput.nullableTimestamps("eventTime", Array(5L, 9L, 5L), Array(true, true, true)),
          WideInput.strings("url", Array("google-a", "other", "google-b")),
        ) ++ pads,
        1,
      ),
    )

  private def padsFollow(rows: List[Row]): Unit =
    rows.foreach { row =>
      val id = row.cells.lift(0) match
        case Some(Cell.Int32(value)) => value
        case other => fail(s"expected an id, got $other")
      (0 until Pads).foreach { pad =>
        row.cells.lift(3 + pad) shouldBe Some(Cell.Int32(id + pad))
      }
    }

  private def ids(rows: List[Row]): Vector[Long] =
    rows.toVector.map { row =>
      row.cells.lift(0) match
        case Some(Cell.Int32(id)) => id.toLong
        case other => fail(s"expected an id, got $other")
    }

  private def duckIds(tables: Map[String, Dataset[Row]], query: String): Vector[Long] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      val _ = statement.execute("CREATE TABLE hits (id INTEGER, eventTime BIGINT, url VARCHAR)")
      tables.get("hits").foreach { data =>
        data.collect().foreach { row =>
          val id = row.cells.lift(0) match
            case Some(Cell.Int32(value)) => value
            case other => fail(s"expected an id, got $other")
          val url = row.cells.lift(2) match
            case Some(Cell.Utf8(value)) => value.replace("'", "''")
            case other => fail(s"expected a url, got $other")
          val time = row.cells.lift(1) match
            case Some(Cell.Timestamp(value)) => value.toString
            case Some(Cell.Null) => "NULL"
            case other => fail(s"expected a timestamp, got $other")
          val _ = statement.execute(s"INSERT INTO hits VALUES ($id, $time, '$url')")
        }
      }
      val result = statement.executeQuery(query)
      try readIds(result)
      finally result.close()
    finally connection.close()

  private def readIds(result: ResultSet): Vector[Long] =
    def loop(acc: Vector[Long]): Vector[Long] =
      if result.next() then loop(acc :+ result.getLong(1))
      else acc
    loop(Vector.empty)
