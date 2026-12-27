package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * A lone sum, min, or max reads the global columnar group. The expected values are worked out by
 * hand from the fixture arrays. Every case runs columnar and with columnar execution off, and the
 * two results must agree.
 */
class TestSqlScalarAggregate extends AnyFlatSpec with Matchers with SqlBatch:

  "a lone sum" should "add an int column" in {
    value("select sum(n) from t", table(2)(WideInput.ints("n", Array(1, 2, 3, 4, 5)))) shouldBe 15L
  }

  it should "add a long column" in {
    value("select sum(n) from t", table(2)(WideInput.longs("n", Array(10L, -3L, 7L)))) shouldBe 14L
  }

  it should "add a long expression" in {
    // 10 + 1, -3 + 1, 7 + 1: 11 - 2 + 8 = 17.
    value(
      "select sum(n + 1) from t",
      table(2)(WideInput.longs("n", Array(10L, -3L, 7L))),
    ) shouldBe 17L
  }

  it should "add a case" in {
    // Rows 3, 4, 5 are above 2: three ones.
    value(
      "select sum(case when n > 2 then 1 else 0 end) from t",
      table(2)(WideInput.ints("n", Array(1, 2, 3, 4, 5))),
    ) shouldBe 3L
  }

  it should "skip nulls" in {
    value(
      "select sum(n) from t",
      table(2)(WideInput.nullableInts("n", Array(5, 0, -2), Array(true, false, true))),
    ) shouldBe 3L
  }

  it should "be zero for an all-null column" in {
    value(
      "select sum(n) from t",
      table(1)(WideInput.nullableLongs("n", Array(1L, 2L), Array(false, false))),
    ) shouldBe 0L
  }

  it should "be zero for an empty input" in {
    value("select sum(n) from t", table(1)(WideInput.ints("n", Array.emptyIntArray))) shouldBe 0L
  }

  it should "refuse long overflow" in {
    val failure = the[IllegalArgumentException] thrownBy {
      val _ = once(
        "select sum(n) from t",
        table(1)(WideInput.longs("n", Array(Long.MaxValue, 1L))),
        columnar = true,
      )
    }
    failure.getMessage should include("sum overflows 64-bit integer")
  }

  it should "see only the rows a filter keeps" in {
    value(
      "select sum(n) from t where n > 2",
      table(2)(WideInput.ints("n", Array(1, 2, 3, 4, 5))),
    ) shouldBe 12L
  }

  "a lone min and max" should "read an int column" in {
    val input = table(2)(WideInput.ints("n", Array(4, -8, 9, 1)))
    value("select min(n) from t", input) shouldBe -8L
    value("select max(n) from t", input) shouldBe 9L
  }

  it should "read a long column" in {
    val input = table(2)(WideInput.longs("n", Array(10L, -3L, 7L)))
    value("select min(n) from t", input) shouldBe -3L
    value("select max(n) from t", input) shouldBe 10L
  }

  it should "skip nulls" in {
    val input =
      table(2)(WideInput.nullableInts("n", Array(5, 0, -2), Array(true, false, true)))
    value("select min(n) from t", input) shouldBe -2L
    value("select max(n) from t", input) shouldBe 5L
  }

  it should "be zero for an all-null column" in {
    val input =
      table(1)(WideInput.nullableInts("n", Array(1, 2), Array(false, false)))
    value("select min(n) from t", input) shouldBe 0L
    value("select max(n) from t", input) shouldBe 0L
  }

  it should "be zero for an empty input" in {
    val input = table(1)(WideInput.longs("n", Array.emptyLongArray))
    value("select min(n) from t", input) shouldBe 0L
    value("select max(n) from t", input) shouldBe 0L
  }

  it should "see only the rows a filter keeps" in {
    val input = table(2)(WideInput.ints("n", Array(1, 2, 3, 4, 5)))
    value("select min(n) from t where n > 2", input) shouldBe 3L
    value("select max(n) from t where n > 2", input) shouldBe 5L
  }

  "a lone min over a join" should "refuse an all-null measure" in {
    val failure = the[IllegalArgumentException] thrownBy {
      val _ = once(
        "select min(v) from a join b on a.k = b.k",
        joinTables,
        columnar = true,
      )
    }
    failure.getMessage should include("empty column is not supported")
  }

  "a parquet table" should "sum, min, and max without decoding the input rows" in {
    withParquet { tables =>
      // n runs 1..200: sum 20100, min 1, max 200.
      value("select sum(n) from t", tables) shouldBe 20100L
      value("select min(n) from t", tables) shouldBe 1L
      value("select max(n) from t", tables) shouldBe 200L
      EngineConfig.set(base.copy(columnarExecution = true))
      val sink = new CountingSink
      val total = ColumnMetrics.withSink(sink) {
        Sql.run("select sum(n) from t", tables) match
          case QueryResult.Value(result, _) => result
          case QueryResult.Rows(_) => fail("expected a value")
      }
      total shouldBe 20100L
      sink.batchCount should be > 0L
      // The group folds batches. Only the one-row group output is ever decoded as cells.
      sink.decodedValueCount should be <= 1L
    }
  }

  private val joinTables: Map[String, Dataset[Row]] =
    Map(
      "a" -> DatasetPlans.ofColumns(Vector(WideInput.ints("k", Array(1))), 1),
      "b" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1)),
          WideInput.nullableInts("v", Array(5), Array(false)),
        ),
        1,
      ),
    )

  private def withParquet(body: Map[String, Dataset[Row]] => Unit): Unit =
    val dir = Files.createTempDirectory("scalar-aggregate")
    val path: Path = dir.resolve("t.parquet")
    val source = DatasetPlans.ofColumns(
      Vector(WideInput.ints("n", Array.tabulate(200)(index => index + 1))),
      1,
    )
    ParquetWriter.write(source, path, rowGroupRows = 64)
    body(
      Map(
        "t" -> Dataset.fromSource(
          ParquetReader.source(path, Vector(ColumnField("n", ColumnKind.Int32))),
        ),
      ),
    )

  private def value(sql: String, input: Map[String, Dataset[Row]]): Long =
    val columnar = once(sql, input, columnar = true)
    val rows = once(sql, input, columnar = false)
    columnar shouldBe rows
    columnar

  private def once(sql: String, input: Map[String, Dataset[Row]], columnar: Boolean): Long =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, input) match
      case QueryResult.Value(result, _) => result
      case QueryResult.Rows(_) => fail(s"expected a value: $sql")
