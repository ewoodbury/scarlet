package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * Published ClickBench tails on the slice tables. The checker compares the two execution paths
 * and, where a value is pinned, folds the slice. It does not sort outside the engine.
 */
class TestSqlPins extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "query 7" should "order the adv engine counts" in {
    val (rows, rowPath, shape) = both(
      """select AdvEngineID, count(*) from hits
        |where AdvEngineID <> 0 group by AdvEngineID
        |order by count(*) desc""".stripMargin,
      Map("hits" -> ClickBenchSlice.scan()),
    )
    shape shouldBe "WideProject(WideSort(WideGroup(WideFilter0(Scan))))"
    val counts = advCounts(ClickBenchSlice.scan().collect(), dropZero = true)
    sameGroups(rows, counts, intAt)
    sameGroups(rowPath, counts, intAt)
    descending(rows.map(row => longAt(row, 1))) shouldBe true
    descending(rowPath.map(row => longAt(row, 1))) shouldBe true
  }

  "query 9" should "limit the region average" in {
    val (rows, rowPath, shape) = both(
      """select RegionID, sum(AdvEngineID), count(*) as c, avg(ResolutionWidth),
        |count(distinct UserID) from hits group by RegionID
        |order by c desc limit 10""".stripMargin,
      Map("hits" -> ClickBenchSlice.regionHits()),
    )
    shape shouldBe
      "WideLimit(WideProject(WideSort(WideCompute(WideCompute(WideCompute(WideGroupList(Scan)))))))"
    sameOrder(rows, rowPath)
    rows.length shouldBe 5
    rows.map(row => intAt(row, 0)) shouldBe List(0, 1, 2, 3, 4)
    rows.map(row => longAt(row, 2)) shouldBe List(820L, 819L, 819L, 819L, 819L)
  }

  "query 12" should "limit phrases by count" in {
    val (rows, rowPath, shape) = both(
      """select SearchPhrase, count(*) as c from hits
        |where SearchPhrase <> '' group by SearchPhrase
        |order by c desc limit 10""".stripMargin,
      Map("hits" -> ClickBenchSlice.phrases()),
    )
    shape shouldBe "WideLimit(WideProject(WideSort(WideGroup(WideFilter3(Scan)))))"
    val counts = textCounts(ClickBenchSlice.phrases().collect(), 3)
    sameGroups(rows, counts, textAt)
    sameGroups(rowPath, counts, textAt)
    descending(rows.map(row => longAt(row, 1))) shouldBe true
    descending(rowPath.map(row => longAt(row, 1))) shouldBe true
  }

  "query 15" should "limit users by count" in {
    val (rows, rowPath, shape) = both(
      """select UserID, count(*) from hits group by UserID
        |order by count(*) desc limit 10""".stripMargin,
      Map("hits" -> ClickBenchSlice.scan()),
    )
    shape shouldBe "WideLimit(WideProject(WideSort(WideGroup(Scan))))"
    // Every count is 1. WideGroup order is not a contract, so the ten keys differ by kernel.
    limitedCounts(rows, 1)
    limitedCounts(rowPath, 1)
  }

  "query 17" should "limit two keys without an order" in {
    val (rows, rowPath, shape) = both(
      """select UserID, SearchPhrase, count(*) from hits
        |group by UserID, SearchPhrase limit 10""".stripMargin,
      Map("hits" -> ClickBenchSlice.phrases()),
    )
    shape shouldBe "WideLimit(WideProject(WideGroup(Scan)))"
    // No order by. Each kernel keeps ten groups from its own group order.
    limitedCounts(rows, 2)
    limitedCounts(rowPath, 2)
  }

  "query 22" should "limit two string mins" in {
    val (rows, rowPath, shape) = both(
      """select SearchPhrase, min(URL), min(Title), count(*) as c, count(distinct UserID)
        |from hits where Title like '%Google%' and URL not like '%.google.%'
        |and SearchPhrase <> ''
        |group by SearchPhrase order by c desc limit 10""".stripMargin,
      Map("hits" -> ClickBenchSlice.searchHits()),
    )
    shape shouldBe "WideLimit(WideProject(WideSort(WideGroupList(WideFilter3(WideFilter4(WideFilter5(Scan)))))))"
    sameOrder(rows, rowPath)
    rows.length should be >= 1
    rows.length should be <= 10
    descending(rows.map(row => longAt(row, 3))) shouldBe true
  }

  "query 26" should "sort by EventTime before the project" in {
    val (rows, rowPath, shape) = both(
      """select SearchPhrase from hits where SearchPhrase <> ''
        |order by EventTime, SearchPhrase limit 10""".stripMargin,
      Map("hits" -> ClickBenchSlice.timedPhrases()),
    )
    shape shouldBe "WideLimit(WideProject(WideSort(WideFilter1(WideSort(WideFilter1(Scan))))))"
    sameOrder(rows, rowPath)
    val hand = ClickBenchSlice.timedPhrases().collect().toList.take(10).map(row => textAt(row, 1))
    rows.map(row => textAt(row, 0)) shouldBe hand
  }

  /**
   * CounterID is not in this slice, so AdvEngineID stands in. The published threshold of 100000
   * does not fit 4096 rows; 400 keeps every AdvEngineID group.
   */
  "query 27" should "average URL length with AdvEngineID standing in for CounterID" in {
    val (rows, rowPath, shape) = both(
      """select AdvEngineID, avg(length(URL)) as l, count(*) as c from hits
        |where URL <> '' group by AdvEngineID
        |having count(*) > 400 order by l desc limit 25""".stripMargin,
      Map("hits" -> ClickBenchSlice.urls()),
    )
    shape shouldBe "WideLimit(WideProject(WideSort(WideFilter1(WideCompute(WideCompute(WideCompute(WideGroupList(WideCompute(WideFilter3(Scan))))))))))"
    sameOrder(rows, rowPath)
    rows.length shouldBe 8
    val expected = urlAverages(ClickBenchSlice.urls().collect())
    rows.foreach { row =>
      val key = intAt(row, 0)
      val (average, count) = expected.getOrElse(key, fail(s"missing group $key"))
      doubleAt(row, 1) shouldBe average
      longAt(row, 2) shouldBe count
      count should be > 400L
    }
    descendingDoubles(rows.map(row => doubleAt(row, 1))) shouldBe true
  }

  "query 33" should "limit URLs by count" in {
    val (rows, rowPath, shape) = both(
      """select URL, count(*) as c from hits group by URL
        |order by c desc limit 10""".stripMargin,
      Map("hits" -> ClickBenchSlice.urls()),
    )
    shape shouldBe "WideLimit(WideProject(WideSort(WideGroup(Scan))))"
    val counts = textCounts(ClickBenchSlice.urls().collect(), 3)
    sameGroups(rows, counts, textAt)
    sameGroups(rowPath, counts, textAt)
    descending(rows.map(row => longAt(row, 1))) shouldBe true
    descending(rowPath.map(row => longAt(row, 1))) shouldBe true
  }

  "having" should "keep groups above the count" in {
    val (rows, rowPath, shape) = both(
      """select AdvEngineID, count(*) from hits group by AdvEngineID
        |having count(*) > 400""".stripMargin,
      Map("hits" -> ClickBenchSlice.scan()),
    )
    shape shouldBe "WideProject(WideFilter1(WideGroup(Scan)))"
    val counts = advCounts(ClickBenchSlice.scan().collect(), dropZero = false)
    sameGroups(rows, counts, intAt)
    sameGroups(rowPath, counts, intAt)
    rows.map(row => longAt(row, 1)).forall(count => count > 400L) shouldBe true
  }

  "having and" should "combine count and max" in {
    val (rows, rowPath, shape) = both(
      """select AdvEngineID, count(*) from hits group by AdvEngineID
        |having count(*) > 400 and max(AdvEngineID) < 4""".stripMargin,
      Map("hits" -> ClickBenchSlice.scan()),
    )
    shape shouldBe "WideProject(WideFilter4(WideFilter1(WideGroup(Scan))))"
    rows.map(row => intAt(row, 0)).toSet shouldBe Set(0, 1, 2, 3)
    rowPath.map(row => intAt(row, 0)).toSet shouldBe Set(0, 1, 2, 3)
  }

  // count(column) counts non-null values, and there is no kernel for that yet.
  "a column count" should "stay out" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select count(id) from tiny", Map("tiny" -> tiny()))
    }
    thrown.getMessage should include("count of a column is not supported")
  }

  private def both(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
  ): (List[WideRow], List[WideRow], String) =
    def read(columnar: Boolean): (List[WideRow], String) =
      ScarletConf.set(base.copy(columnarExecution = columnar))
      Sql.run(sql, tables) match
        case SqlResult.Rows(rows) =>
          val shape = ColumnarPlanner.lower(rows.plan).map(_.shape).getOrElse("none")
          if columnar then shape should not be "none"
          (rows.collect().toList, shape)
        case SqlResult.Value(_, _) => fail(s"expected rows: $sql")
    val columnar = read(true)
    val rows = read(false)
    (columnar._1, rows._1, columnar._2)

  private def sameOrder(left: List[WideRow], right: List[WideRow]): Unit =
    left.map(_.cells) shouldBe right.map(_.cells)

  private def limitedCounts(rows: List[WideRow], countAt: Int): Unit =
    rows.length shouldBe 10
    rows.map(row => longAt(row, countAt)) shouldBe List.fill(10)(1L)

  private def sameGroups[K](
      rows: List[WideRow],
      expected: Map[K, Long],
      keyOf: (WideRow, Int) => K,
  ): Unit =
    rows.map(row => keyOf(row, 0) -> longAt(row, 1)).toMap shouldBe expected

  private def advCounts(rows: Iterable[WideRow], dropZero: Boolean): Map[Int, Long] =
    rows.foldLeft(Map.empty[Int, Long]) { (acc, row) =>
      row.cells.lift(0) match
        case Some(Cell.Int32(key)) if !dropZero || key != 0 =>
          acc.updated(key, acc.getOrElse(key, 0L) + 1L)
        case _ => acc
    }

  private def textCounts(rows: Iterable[WideRow], ordinal: Int): Map[String, Long] =
    rows.foldLeft(Map.empty[String, Long]) { (acc, row) =>
      row.cells.lift(ordinal) match
        case Some(Cell.Utf8(text)) =>
          acc.updated(text, acc.getOrElse(text, 0L) + 1L)
        case _ => acc
    }

  private def urlAverages(rows: Iterable[WideRow]): Map[Int, (Double, Long)] =
    rows
      .foldLeft(Map.empty[Int, (Long, Long)]) { (acc, row) =>
        (row.cells.lift(0), row.cells.lift(3)) match
          case (Some(Cell.Int32(key)), Some(Cell.Utf8(url))) if url.nonEmpty =>
            val (sum, count) = acc.getOrElse(key, (0L, 0L))
            acc.updated(key, (sum + url.length.toLong, count + 1L))
          case _ => acc
      }
      .map { case (key, (sum, count)) =>
        key -> (sum.toDouble / count.toDouble, count)
      }

  private def descending(counts: List[Long]): Boolean =
    counts
      .foldLeft(Option(Long.MaxValue)) { (previous, count) =>
        previous match
          case Some(prior) if count <= prior => Some(count)
          case _ => None
      }
      .isDefined

  private def descendingDoubles(values: List[Double]): Boolean =
    values
      .foldLeft(Option(Double.PositiveInfinity)) { (previous, value) =>
        previous match
          case Some(prior) if value <= prior => Some(value)
          case _ => None
      }
      .isDefined

  private def intAt(row: WideRow, ordinal: Int): Int = row.cells.lift(ordinal) match
    case Some(Cell.Int32(value)) => value
    case _ => fail(s"missing int at $ordinal")

  private def longAt(row: WideRow, ordinal: Int): Long = row.cells.lift(ordinal) match
    case Some(Cell.Int64(value)) => value
    case _ => fail(s"missing long at $ordinal")

  private def doubleAt(row: WideRow, ordinal: Int): Double = row.cells.lift(ordinal) match
    case Some(Cell.Float64(value)) => value
    case _ => fail(s"missing double at $ordinal")

  private def textAt(row: WideRow, ordinal: Int): String = row.cells.lift(ordinal) match
    case Some(Cell.Utf8(value)) => value
    case _ => fail(s"missing text at $ordinal")

  private def tiny(): DistCollection[WideRow] =
    DistCollection.ofColumns(Vector(WideInput.ints("id", Array(1, 2, 3, 4))), 2)
