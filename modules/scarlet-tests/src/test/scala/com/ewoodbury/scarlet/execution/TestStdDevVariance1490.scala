package com.ewoodbury.scarlet.execution

import java.nio.file.Files

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Measure, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Assignment 1490: stddev and variance over grouped and global queries against DuckDB. */
final class TestStdDevVariance1490 extends AnyFlatSpec with Matchers with SqlQueryCheck:

  private val ids = Array(1, 1, 1, 1, 2, 2, 2, 3, 3, 4)
  private val ints = Array[Int](1, 2, 3, 4, 10, 11, 12, 5, 5, 0)
  private val present = Array(true, true, true, false, true, true, true, true, true, true)
  private val intsNullable = Array[Int](1, 2, 3, 0, 10, 11, 12, 5, 5, 0)
  private val longsNullable =
    Array[Long](1000000000L, 1000000001L, 1000000002L, 0L, 7L, 7L, 7L, -5L, -6L, 0L)
  private val doublesNullable = Array[Double](1.0, 2.0, 3.0, 0.0, 10.5, 11.5, 12.5, 5.0, 5.0, 0.0)
  private val floatsNullable = doublesNullable.map(_.toFloat)
  private val decimalsNullable =
    Array[Long](1000L, 2000L, 3000L, 0L, 1050L, 1150L, 1250L, 500L, 500L, 0L)

  private val table: Dataset[Row] =
    Dataset.fromColumns(
      Vector(
        Column.int32("g", ids),
        Column.nullableInt32("i", intsNullable, present),
        Column.nullableInt64("l", longsNullable, present),
        Column.nullableFloat64("d", doublesNullable, present),
        Column.nullableFloat32("f", floatsNullable, present),
        Column.nullableDecimal("dec", 18, 2, decimalsNullable, present),
      ),
    )

  private def run(sql: String, input: Map[String, Dataset[Row]]): List[Vector[Cell]] =
    Sql.run(sql, input) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case QueryResult.Value(value, _) =>
        List(Vector(value.map(Cell.Int64(_)).getOrElse(Cell.Null)))

  private def closeCell(actual: Cell, wanted: Cell): Boolean =
    (actual, wanted) match
      case (Cell.Null, Cell.Null) => true
      case (Cell.Float64(a), Cell.Float64(b)) =>
        if java.lang.Double.isNaN(a) || java.lang.Double.isNaN(b) then
          java.lang.Double.isNaN(a) && java.lang.Double.isNaN(b)
        else if java.lang.Double.isInfinite(a) || java.lang.Double.isInfinite(b) then a == b
        else math.abs(a - b) <= 1e-12 * math.max(1.0, math.max(math.abs(a), math.abs(b)))
      case (Cell.Int32(a), Cell.Int32(b)) => a == b
      case (Cell.Int64(a), Cell.Int64(b)) => a == b
      case other => other._1 == other._2

  private def agrees(sql: String, input: Map[String, Dataset[Row]] = Map("t" -> table)): Unit =
    val ours = run(sql, input)
    val duck = DuckConformance.query(sql, input)
    withClue(s"$sql\nours=$ours\nduck=$duck\n") {
      ours.size shouldBe duck.size
      ours.zip(duck).foreach { case (a, b) =>
        a.size shouldBe b.size
        a.zip(b).foreach { case (x, y) => closeCell(x, y) shouldBe true }
      }
    }

  private def wide(count: Int): Dataset[Row] =
    def present(every: Int) = Array.tabulate(count)(_ % every != 0)
    Dataset.fromColumns(
      Vector(
        Column.nullableInt32("a", Array.tabulate(count)(_ % 7), present(11)),
        Column.int64("b", Array.tabulate(count)(i => (i / 3) % 400L)),
        Column.nullableUtf8("c", Array.tabulate(count)(i => s"wört ${i % 5}"), present(13)),
        Column.nullableInt32(
          "q",
          Array.tabulate(count)(i => (i * 7919L % 1000L).toInt),
          present(17),
        ),
        Column
          .nullableFloat64("x", Array.tabulate(count)(i => (i * 31L % 977L) * 0.25), present(5)),
        Column.nullableDecimal("m", 9, 2, Array.tabulate(count)(i => i * 13L % 5000L), present(19)),
      ),
    )

  private def spreads(count: Int): Unit =
    val input = Map("t" -> wide(count))
    Vector("a, b", "a, c", "a, b, c", "c").foreach { keys =>
      val order = s"from t group by $keys order by $keys"
      agrees(s"select $keys, stddev_samp(q), avg(q) $order", input)
      agrees(s"select $keys, var_pop(x), sum(q), min(c), count(*), stddev(x) $order", input)
      agrees(s"select $keys, stddev_pop(m), variance(q), max(x), count(m) $order", input)
    }
    agrees("select stddev(q), avg(q), count(*), max(c), var_pop(m) from t", input)

  "several keys or other measures" should "match DuckDB" in {
    spreads(20000)
    spreads(40)
  }

  "stddev and variance" should "match DuckDB on every numeric kind, empty and null groups" in {
    val queries = Vector(
      "select stddev_samp(i), stddev_pop(i), var_samp(i), var_pop(i), stddev(i), variance(i) from t",
      "select stddev_samp(l), stddev_pop(l), var_samp(l), var_pop(l) from t",
      "select stddev_samp(d), stddev_pop(d), var_samp(d), var_pop(d) from t",
      "select stddev_samp(f), stddev_pop(f), var_samp(f), var_pop(f) from t",
      "select stddev_samp(dec), stddev_pop(dec), var_samp(dec), var_pop(dec) from t",
      "select g, count(*), stddev_samp(i), stddev_pop(i), var_samp(i), var_pop(i) from t group by g order by g",
      "select g, stddev_samp(l), stddev_pop(l), var_samp(l), var_pop(l) from t group by g order by g",
      "select g, stddev_samp(d), stddev_pop(d), var_samp(d), var_pop(d) from t group by g order by g",
      "select g, stddev_samp(f), stddev_pop(f), var_samp(f), var_pop(f) from t group by g order by g",
      "select g, stddev_samp(dec), stddev_pop(dec), var_samp(dec), var_pop(dec) from t group by g order by g",
    )
    queries.foreach(sql => withClue(sql)(agrees(sql)))
    agrees("select stddev_samp(i), stddev_pop(i) from t where g = 99")
    agrees("select stddev_samp(i), stddev_pop(i) from t where g = 99")
    agrees("select g, stddev_samp(i), stddev_pop(i) from t where g = 3 group by g")
  }

  it should "handle one value, equal values and a large mean with a small spread" in {
    val one = Dataset.fromColumns(
      Vector(Column.int32("g", Array(1)), Column.float64("x", Array(7.5))),
    )
    val equals = Dataset.fromColumns(
      Vector(
        Column.int32("g", Array(1, 1, 1, 2)),
        Column.float64("x", Array(1e9, 1e9, 1e9, 1e9)),
      ),
    )
    agrees("select stddev_samp(x), stddev_pop(x), var_samp(x), var_pop(x) from t", Map("t" -> one))
    agrees(
      "select stddev_samp(x), stddev_pop(x), var_samp(x), var_pop(x) from t",
      Map("t" -> equals),
    )
    agrees(
      "select g, stddev_samp(x), stddev_pop(x), var_samp(x), var_pop(x) from t group by g order by g",
      Map("t" -> equals),
    )
    val spread = Array(5.0, 7.0, 11.0, 3.0, 19.0)
    val large = Dataset.fromColumns(
      Vector(
        Column.int32("g", Array.tabulate(200)(i => i % 3)),
        Column.float64("x", Array.tabulate(200)(i => 1.0e9 + spread(i % 5))),
      ),
    )
    agrees(
      "select stddev_samp(x), stddev_pop(x), var_samp(x), var_pop(x) from t",
      Map("t" -> large),
    )
    agrees(
      "select g, stddev_samp(x), stddev_pop(x), var_samp(x), var_pop(x) from t group by g order by g",
      Map("t" -> large),
    )
  }

  it should "work in expressions, HAVING, FILTER, ROLLUP, joins and DISTINCT" in {
    val other = Dataset.fromColumns(
      Vector(Column.int32("g", Array(1, 2, 3, 4)), Column.int32("k", Array(10, 20, 30, 40))),
    )
    val input = Map("t" -> table, "u" -> other)
    val queries = Vector(
      "select stddev_samp(i) / avg(i) from t",
      "select g, stddev_samp(i) / avg(i) from t group by g order by g",
      "select g, stddev_samp(i) as s from t group by g having stddev_samp(i) > 1 order by g",
      "select stddev_samp(i) filter (where g = 1), avg(i) filter (where g = 1) from t",
      "select g, stddev_samp(i) filter (where g > 1) from t group by g order by g",
      "select g, stddev_samp(i), var_pop(i) from t group by rollup(g) order by g nulls last",
      "select t.g, stddev_samp(t.i), var_pop(t.l) from t join u on t.g = u.g group by t.g order by t.g",
      "select distinct stddev_samp(i) from t group by g order by 1",
      "select g, variance(i) from t group by g having variance(i) > 5 order by g",
      "select g, stddev_samp(i) from t group by g order by stddev_samp(i)",
      "select count(distinct g), stddev_samp(i), var_pop(i) from t",
      "select g, count(distinct g), stddev_samp(i), var_pop(i) from t group by g order by g",
    )
    queries.foreach(sql => withClue(sql)(agrees(sql, input)))
  }

  it should "match DuckDB with NaN, infinity and nulls" in {
    val special = Dataset.fromColumns(
      Vector(
        Column.int32("g", Array(1, 1, 1, 2, 2, 3, 3)),
        Column.float64(
          "x",
          Array(
            Double.NaN,
            1.0,
            2.0,
            Double.PositiveInfinity,
            1.0,
            Double.PositiveInfinity,
            Double.NegativeInfinity,
          ),
        ),
      ),
    )
    val queries = Vector(
      "select stddev_samp(x), stddev_pop(x), var_samp(x), var_pop(x) from t where g = 1",
      "select stddev_samp(x), stddev_pop(x), var_samp(x), var_pop(x) from t where g = 2",
      "select stddev_samp(x), stddev_pop(x), var_samp(x), var_pop(x) from t where g = 3",
      "select g, stddev_samp(x), stddev_pop(x), var_samp(x), var_pop(x) from t group by g order by g",
    )
    queries.foreach(sql => withClue(sql)(agrees(sql, Map("t" -> special))))
  }

  "the DataFrame group API" should "answer stddev and variance with Measure" in {
    val grouped = DatasetPlans
      .ofColumns(
        Vector(
          WideInput.ints("g", ids),
          WideInput.ints("v", ints),
        ),
        1,
      )
      .groupColumns(
        Vector(0),
        Vector(
          Measure.StdDev(1, sample = true),
          Measure.StdDev(1, sample = false),
          Measure.Variance(1, sample = true),
          Measure.Variance(1, sample = false),
        ),
      )
    val rows = grouped.collect().toList
    rows.size shouldBe 4
    rows.foreach { row =>
      val g = row.cells.headOption.collect { case Cell.Int32(value) => value }
      g shouldBe Some(g.getOrElse(fail("no key")))
    }
    val duck = DuckConformance.query(
      "select g, count(*), stddev_samp(v), stddev_pop(v), var_samp(v), var_pop(v) from t group by g order by g",
      Map("t" -> Dataset.fromColumns(Vector(Column.int32("g", ids), Column.int32("v", ints)))),
    )
    val ours = rows
      .map(row => row.cells)
      .sortBy(cells =>
        cells.headOption match
          case Some(Cell.Int32(g)) => g
          case _ => -1,
      )
    val wanted = duck.sortBy(cells =>
      cells.headOption match
        case Some(Cell.Int32(g)) => g
        case _ => -1,
    )
    ours.size shouldBe wanted.size
    ours.zip(wanted).foreach { case (a, b) =>
      a.zip(b).foreach((x, y) => closeCell(x, y) shouldBe true)
    }
  }

  it should "answer a global DataFrame group with Measure" in {
    val grouped = DatasetPlans
      .ofColumns(
        Vector(WideInput.ints("v", ints)),
        1,
      )
      .groupColumns(
        Vector.empty[Int],
        Vector(Measure.StdDev(0, sample = true), Measure.Variance(0, sample = false)),
      )
    val rows = grouped.collect().toList.map(_.cells)
    val other = DatasetPlans.ofColumns(
      Vector(WideInput.ints("g", ids), WideInput.ints("v", ints)),
      1,
    )
    val duck = DuckConformance.query(
      "select count(*), stddev_samp(v), var_pop(v) from u",
      Map("u" -> other),
    )
    rows.size shouldBe 1
    rows.zip(duck).foreach { case (a, b) =>
      a.zip(b).foreach((x, y) => closeCell(x, y) shouldBe true)
    }
  }

  it should "spill a grouped stddev and a global stddev and match in memory" in {
    val rows = 60000
    val ids = Array.tabulate(rows)(i => i % 23)
    val values = Array.tabulate(rows)(i => (i % 97).toDouble - 50.0)
    val spilling = Dataset.fromColumns(
      Vector(
        Column.int32("g", ids),
        Column.float64("v", values),
      ),
    )
    val groupedSql =
      "select g, stddev_samp(v), stddev_pop(v), var_samp(v), var_pop(v) from t group by g order by g"
    val globalSql = "select stddev_samp(v), var_pop(v), avg(v), count(*) from t"
    val mixedSql =
      "select count(distinct g), stddev_samp(v), var_pop(v), sum(v), min(v), max(v) from t"
    val spreadOnlySql = "select stddev_samp(v), var_pop(v) from t"
    val dir = Files.createTempDirectory("scarlet-stddev-spill")
    val before = EngineConfig.get
    try
      val expected = run(groupedSql, Map("t" -> spilling))
      val expectedGlobal = run(globalSql, Map("t" -> spilling))
      val expectedMixed = run(mixedSql, Map("t" -> spilling))
      val expectedSpreadOnly = run(spreadOnlySql, Map("t" -> spilling))
      val hot = Dataset.fromColumns(
        Vector(
          Column.int32("g", Array.fill(rows)(1)),
          Column.float64("v", values),
        ),
      )
      val hotSql =
        "select g, stddev_samp(v), var_pop(v) from t group by g"
      val expectedHot = run(hotSql, Map("t" -> hot))
      EngineConfig.set(
        before.copy(
          spillEnabled = true,
          spillBudgetBytes = 64L << 10,
          spillDirectory = dir.toString,
          threadPoolSize = 4,
        ),
      )
      val spreadOnlyMeasured = Sql.run(spreadOnlySql, Map("t" -> spilling)) match
        case QueryResult.Rows(found) =>
          val measured = found.collectMeasured()
          (measured.result.toList.map(_.cells), measured.metrics)
        case other => fail(s"expected rows: $other")
      spreadOnlyMeasured._2.spillFileCount should be > 0L
      val spreadOnly = spreadOnlyMeasured._1
      spreadOnly.size shouldBe expectedSpreadOnly.size
      spreadOnly.zip(expectedSpreadOnly).foreach { case (a, b) =>
        a.zip(b).foreach((x, y) => closeCell(x, y) shouldBe true)
      }
      val actualMeasured = Sql.run(groupedSql, Map("t" -> spilling)) match
        case QueryResult.Rows(found) =>
          val measured = found.collectMeasured()
          (measured.result.toList.map(_.cells), measured.metrics)
        case other => fail(s"expected rows: $other")
      actualMeasured._2.spillFileCount should be > 0L
      val actual = actualMeasured._1
      actual.size shouldBe expected.size
      actual.zip(expected).foreach { case (a, b) =>
        a.zip(b).foreach((x, y) => closeCell(x, y) shouldBe true)
      }
      val globalMeasured = Sql.run(globalSql, Map("t" -> spilling)) match
        case QueryResult.Rows(found) =>
          val measured = found.collectMeasured()
          (measured.result.toList.map(_.cells), measured.metrics)
        case other => fail(s"expected rows: $other")
      globalMeasured._2.spillFileCount should be > 0L
      val global = globalMeasured._1
      global.size shouldBe expectedGlobal.size
      global.zip(expectedGlobal).foreach { case (a, b) =>
        a.zip(b).foreach((x, y) => closeCell(x, y) shouldBe true)
      }
      val mixedMeasured = Sql.run(mixedSql, Map("t" -> spilling)) match
        case QueryResult.Rows(found) =>
          val measured = found.collectMeasured()
          (measured.result.toList.map(_.cells), measured.metrics)
        case other => fail(s"expected rows: $other")
      mixedMeasured._2.spillFileCount should be > 0L
      val mixed = mixedMeasured._1
      mixed.size shouldBe expectedMixed.size
      mixed.zip(expectedMixed).foreach { case (a, b) =>
        a.zip(b).foreach((x, y) => closeCell(x, y) shouldBe true)
      }
      val hotMeasured = Sql.run(hotSql, Map("t" -> hot)) match
        case QueryResult.Rows(found) =>
          val measured = found.collectMeasured()
          (measured.result.toList.map(_.cells), measured.metrics)
        case other => fail(s"expected rows: $other")
      hotMeasured._2.spillFileCount should be > 0L
      val hotRows = hotMeasured._1
      hotRows.size shouldBe expectedHot.size
      hotRows.zip(expectedHot).foreach { case (a, b) =>
        a.zip(b).foreach((x, y) => closeCell(x, y) shouldBe true)
      }
    finally
      EngineConfig.set(before)
      val _ = Files.deleteIfExists(dir)
  }

  it should "skip an all-null column and return no rows for a filter that matches no group" in {
    val nullOnly = Dataset.fromColumns(
      Vector(
        Column.int32("g", Array(1, 1, 2)),
        Column.nullableFloat64("x", Array(0.0, 0.0, 0.0), Array(false, false, false)),
      ),
    )
    agrees(
      "select stddev_samp(x), stddev_pop(x), var_samp(x), var_pop(x) from t",
      Map("t" -> nullOnly),
    )
    agrees(
      "select g, stddev_samp(x), stddev_pop(x), var_samp(x), var_pop(x) from t group by g order by g",
      Map("t" -> nullOnly),
    )
    agrees(
      "select stddev_samp(x), stddev_pop(x) from t where g = 99",
      Map("t" -> nullOnly),
    )
    agrees(
      "select g, stddev_samp(x), stddev_pop(x) from t where g = 99 group by g",
      Map("t" -> nullOnly),
    )
  }

  it should "match DuckDB over 200,000 rows on 1 and 8 threads" in {
    val rows = 200000
    val gs = Array.tabulate(rows)(i => i % 5)
    val xs = Array.tabulate(rows)(i => (i % 17) * 0.125 - 1.0)
    val big = Dataset.fromColumns(
      Vector(Column.int32("g", gs), Column.float64("x", xs)),
    )
    val grouped =
      "select g, stddev_samp(x), stddev_pop(x), var_samp(x), var_pop(x) from t group by g order by g"
    val global = "select stddev_samp(x), stddev_pop(x), var_samp(x), var_pop(x) from t"
    val duckGrouped = DuckConformance.query(grouped, Map("t" -> big))
    val duckGlobal = DuckConformance.query(global, Map("t" -> big))
    val before = EngineConfig.get
    try
      Vector(1, 8).foreach { threads =>
        EngineConfig.set(before.copy(threadPoolSize = threads))
        val oursGrouped = run(grouped, Map("t" -> big))
        oursGrouped.size shouldBe duckGrouped.size
        oursGrouped.zip(duckGrouped).foreach { case (a, b) =>
          a.size shouldBe b.size
          a.zip(b).foreach { case (x, y) =>
            withClue(s"threads=$threads grouped ours=$a duck=$b ") {
              closeCell(x, y) shouldBe true
            }
          }
        }
        val oursGlobal = run(global, Map("t" -> big))
        oursGlobal.size shouldBe duckGlobal.size
        oursGlobal.zip(duckGlobal).foreach { case (a, b) =>
          a.size shouldBe b.size
          a.zip(b).foreach { case (x, y) =>
            withClue(s"threads=$threads global ours=$a duck=$b ") {
              closeCell(x, y) shouldBe true
            }
          }
        }
      }
    finally EngineConfig.set(before)
  }

  it should "match DuckDB on a decimal past 18 digits" in {
    val values = Vector(
      new java.math.BigInteger("100000000000000000000"),
      new java.math.BigInteger("100000000000000000001"),
      new java.math.BigInteger("100000000000000000002"),
      new java.math.BigInteger("100000000000000000003"),
      new java.math.BigInteger("900000000000000000000"),
      new java.math.BigInteger("900000000000000000001"),
      new java.math.BigInteger("900000000000000000002"),
      new java.math.BigInteger("900000000000000000003"),
    )
    val highs = values.map(_.shiftRight(64).longValue).toArray
    val lows = values.map(_.longValue).toArray
    val present = Array.fill(values.size)(true)
    val wide = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("g", Array(1, 1, 1, 1, 2, 2, 2, 2)),
        WideInput.ownedWideDecimals("dec38", 38, 0, highs, lows, present),
      ),
      1,
    )
    agrees(
      "select stddev_samp(dec38), stddev_pop(dec38), var_samp(dec38), var_pop(dec38) from t",
      Map("t" -> wide),
    )
    agrees(
      "select g, stddev_samp(dec38), var_pop(dec38) from t group by g order by g",
      Map("t" -> wide),
    )
  }

  "TPC-DS q17 and q39" should "agree with DuckDB" in {
    val q17Tables = Map(
      "item" -> Dataset.fromColumns(
        Vector(
          Column.int32("i_item_sk", Array(1, 2)),
          Column.utf8("i_item_id", Array("I1", "I2")),
          Column.utf8("i_item_desc", Array("Item One", "Item Two")),
        ),
      ),
      "store" -> Dataset.fromColumns(
        Vector(
          Column.int32("s_store_sk", Array(1, 2)),
          Column.utf8("s_state", Array("CA", "NY")),
        ),
      ),
      "date_dim" -> Dataset.fromColumns(
        Vector(
          Column.int32("d_date_sk", Array(10, 11, 12)),
          Column.utf8("d_quarter_name", Array("2001Q1", "2001Q2", "2001Q3")),
        ),
      ),
      "store_sales" -> Dataset.fromColumns(
        Vector(
          Column.int32("ss_quantity", Array(10, 20, 30, 40, 5, 8, 11, 14)),
          Column.int32("ss_sold_date_sk", Array(10, 10, 10, 10, 10, 10, 10, 10)),
          Column.int32("ss_item_sk", Array(1, 1, 1, 1, 2, 2, 2, 2)),
          Column.int32("ss_store_sk", Array(1, 1, 1, 1, 2, 2, 2, 2)),
          Column.int32("ss_customer_sk", Array(1, 2, 3, 4, 5, 6, 7, 8)),
          Column.int32("ss_ticket_number", Array(101, 102, 103, 104, 201, 202, 203, 204)),
        ),
      ),
      "store_returns" -> Dataset.fromColumns(
        Vector(
          Column.int32("sr_return_quantity", Array(1, 2, 3, 4, 1, 1, 1, 1)),
          Column.int32("sr_customer_sk", Array(1, 2, 3, 4, 5, 6, 7, 8)),
          Column.int32("sr_item_sk", Array(1, 1, 1, 1, 2, 2, 2, 2)),
          Column.int32("sr_ticket_number", Array(101, 102, 103, 104, 201, 202, 203, 204)),
          Column.int32("sr_returned_date_sk", Array(10, 11, 12, 10, 10, 11, 12, 10)),
        ),
      ),
      "catalog_sales" -> Dataset.fromColumns(
        Vector(
          Column.int32("cs_quantity", Array(3, 3, 3, 3, 2, 2, 2, 2)),
          Column.int32("cs_bill_customer_sk", Array(1, 2, 3, 4, 5, 6, 7, 8)),
          Column.int32("cs_item_sk", Array(1, 1, 1, 1, 2, 2, 2, 2)),
          Column.int32("cs_sold_date_sk", Array(10, 11, 12, 10, 10, 11, 12, 10)),
        ),
      ),
    )
    val q17 =
      """select i_item_id, i_item_desc, s_state,
        | count(ss_quantity) as store_sales_quantitycount,
        | avg(ss_quantity) as store_sales_quantityave,
        | stddev_samp(ss_quantity) as store_sales_quantitystdev,
        | stddev_samp(ss_quantity)/avg(ss_quantity) as store_sales_quantitycov,
        | count(sr_return_quantity) as store_returns_quantitycount,
        | avg(sr_return_quantity) as store_returns_quantityave,
        | stddev_samp(sr_return_quantity) as store_returns_quantitystdev,
        | stddev_samp(sr_return_quantity)/avg(sr_return_quantity) as store_returns_quantitycov,
        | count(cs_quantity) as catalog_sales_quantitycount,
        | avg(cs_quantity) as catalog_sales_quantityave,
        | stddev_samp(cs_quantity) as catalog_sales_quantitystdev,
        | stddev_samp(cs_quantity)/avg(cs_quantity) as catalog_sales_quantitycov
        |from store_sales, store_returns, catalog_sales,
        | date_dim d1, date_dim d2, date_dim d3, store, item
        |where d1.d_quarter_name = '2001Q1'
        | and d1.d_date_sk = ss_sold_date_sk
        | and i_item_sk = ss_item_sk
        | and s_store_sk = ss_store_sk
        | and ss_customer_sk = sr_customer_sk
        | and ss_item_sk = sr_item_sk
        | and ss_ticket_number = sr_ticket_number
        | and sr_returned_date_sk = d2.d_date_sk
        | and d2.d_quarter_name in ('2001Q1','2001Q2','2001Q3')
        | and sr_customer_sk = cs_bill_customer_sk
        | and sr_item_sk = cs_item_sk
        | and cs_sold_date_sk = d3.d_date_sk
        | and d3.d_quarter_name in ('2001Q1','2001Q2','2001Q3')
        |group by i_item_id, i_item_desc, s_state
        |order by i_item_id, i_item_desc, s_state
        |limit 100""".stripMargin
    agrees(q17, q17Tables)

    val q39Tables = Map(
      "warehouse" -> Dataset.fromColumns(
        Vector(
          Column.int32("w_warehouse_sk", Array(1)),
          Column.utf8("w_warehouse_name", Array("W1")),
        ),
      ),
      "item" -> Dataset.fromColumns(
        Vector(Column.int32("i_item_sk", Array(1))),
      ),
      "date_dim" -> Dataset.fromColumns(
        Vector(
          Column.int32("d_date_sk", Array(10, 20)),
          Column.int32("d_year", Array(2001, 2001)),
          Column.int32("d_moy", Array(1, 2)),
        ),
      ),
      "inventory" -> Dataset.fromColumns(
        Vector(
          Column.int32("inv_date_sk", Array(10, 10, 10, 10, 20, 20, 20, 20)),
          Column.int32("inv_item_sk", Array(1, 1, 1, 1, 1, 1, 1, 1)),
          Column.int32("inv_warehouse_sk", Array(1, 1, 1, 1, 1, 1, 1, 1)),
          Column.int32("inv_quantity_on_hand", Array(0, 0, 0, 10, 0, 0, 0, 10)),
        ),
      ),
    )
    val q39 =
      """with inv as
        |(select w_warehouse_name, w_warehouse_sk, i_item_sk, d_moy,
        | stdev, mean, case mean when 0 then null else stdev/mean end cov
        | from (select w_warehouse_name, w_warehouse_sk, i_item_sk, d_moy,
        |  stddev_samp(inv_quantity_on_hand) stdev,
        |  avg(inv_quantity_on_hand) mean
        |  from inventory, item, warehouse, date_dim
        |  where inv_item_sk = i_item_sk
        |   and inv_warehouse_sk = w_warehouse_sk
        |   and inv_date_sk = d_date_sk
        |   and d_year = 2001
        |  group by w_warehouse_name, w_warehouse_sk, i_item_sk, d_moy) foo
        | where case mean when 0 then 0 else stdev/mean end > 1)
        |select inv1.w_warehouse_sk, inv1.i_item_sk, inv1.d_moy, inv1.mean, inv1.cov,
        | inv2.w_warehouse_sk, inv2.i_item_sk, inv2.d_moy, inv2.mean, inv2.cov
        |from inv inv1, inv inv2
        |where inv1.i_item_sk = inv2.i_item_sk
        | and inv1.w_warehouse_sk = inv2.w_warehouse_sk
        | and inv1.d_moy = 1
        | and inv2.d_moy = 1 + 1
        |order by inv1.w_warehouse_sk, inv1.i_item_sk, inv1.d_moy, inv1.mean, inv1.cov,
        | inv2.d_moy, inv2.mean, inv2.cov""".stripMargin
    agrees(q39, q39Tables)
  }

  "stddev and variance" should "refuse non-numeric kinds and windows by name" in {
    val input = Map(
      "t" -> Dataset.fromColumns(
        Vector(Column.int32("g", Array(1)), Column.utf8("s", Array("x"))),
      ),
    )
    val refused = the[IllegalArgumentException] thrownBy {
      val _ = run("select stddev_samp(s) from t", input)
    }
    refused.getMessage should include("stddev_samp")
    val window = the[IllegalArgumentException] thrownBy {
      val _ = run("select stddev_samp(g) over () from t", input)
    }
    window.getMessage should include("stddev_samp")
  }
