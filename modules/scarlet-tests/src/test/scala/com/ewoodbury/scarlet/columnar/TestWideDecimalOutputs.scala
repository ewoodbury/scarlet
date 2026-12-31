package com.ewoodbury.scarlet.columnar

import java.math.{BigDecimal, BigInteger}
import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.io.{CsvWriter, NdjsonWriter}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * What a host reads and writes when a decimal sum has more than 18 digits: batches, spill files,
 * and CSV, NDJSON and Parquet files that DuckDB reads back.
 */
class TestWideDecimalOutputs extends AnyFlatSpec with Matchers:

  ExecutionModuleSupport.initialize()

  private val top = 999999999999999999L

  /** Group 0 sums past 18 digits, 1 is negative past 18, 2 is short, and 3 has no value. */
  private val input = Dataset.fromColumns(
    Vector(
      Column.int32("g", Array(0, 0, 0, 1, 1, 1, 2, 3)),
      Column.nullableDecimal(
        "d",
        18,
        2,
        Array(top, top, top, -top, -top, -5L, 125L, 7L),
        Array(true, true, true, true, true, true, true, false),
      ),
    ),
  )

  private val sums = Vector(
    BigInteger.valueOf(top).multiply(BigInteger.valueOf(3)),
    BigInteger.valueOf(top).multiply(BigInteger.valueOf(-2)).subtract(BigInteger.valueOf(5)),
    BigInteger.valueOf(125),
  ).map(new BigDecimal(_, 2))

  private def summed(sql: String): Dataset[Row] =
    Sql.run(sql, Map("t" -> input)) match
      case QueryResult.Rows(found) => found
      case other => fail(s"not rows: $other")

  private def grouped(): Dataset[Row] =
    summed("select g, sum(d) as v from t group by g order by g")

  "a batch" should "read a long sum as decimals and refuse to read it as longs" in {
    val batches = grouped().collectColumns()
    val found = batches.flatMap { batch =>
      batch.decimals(1).toVector.zip(batch.presence(1)).collect { case (value, true) => value }
    }
    found shouldBe sums
    batches.map(_.presence(1).count(identity)).sum shouldBe 3
    val refusal = the[IllegalArgumentException] thrownBy batches.map(_.longs(1).length)
    refusal.getMessage should include("more than 18 digits")
    // A sum whose values are short reads both ways.
    val short = summed("select sum(d) as v from t where g = 2").collectColumns()
    short.flatMap(_.longs(0)) shouldBe Vector(125L)
    short.flatMap(_.decimals(0)) shouldBe Vector(new BigDecimal("1.25"))
  }

  private def withFile(name: String)(body: Path => Unit): Unit =
    val directory = Files.createTempDirectory("scarlet-wide-decimal-files")
    val path = directory.resolve(name)
    try body(path)
    finally
      val _ = Files.deleteIfExists(path)
      val _ = Files.deleteIfExists(directory)

  private def duck(source: String): Vector[(Int, Option[BigDecimal])] =
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val rows = connection
        .createStatement()
        .executeQuery(
          s"select g::integer, v::decimal(38,2) from $source order by g",
        )
      Iterator
        .continually(rows.next())
        .takeWhile(identity)
        .map(_ => (rows.getInt(1), Option(rows.getBigDecimal(2))))
        .toVector
    finally connection.close()

  private val written: Vector[(Int, Option[BigDecimal])] =
    sums.zipWithIndex.map((sum, group) => (group, Option(sum))) :+ (3 -> None)

  "a CSV file" should "hold every digit" in withFile("sums.csv") { path =>
    CsvWriter.write(grouped(), path)
    duck(s"read_csv('$path', all_varchar = true)") shouldBe written
  }

  "an NDJSON file" should "hold every digit" in withFile("sums.ndjson") { path =>
    NdjsonWriter.write(grouped(), path)
    val lines = Files.readString(path).linesIterator.toVector
    lines.size shouldBe 4
    lines.zip(sums).foreach((line, sum) => line should include(sum.toPlainString))
  }

  private def kinds(precision: Int): Vector[ColumnField] =
    Vector(
      ColumnField("g", ColumnKind.Int32),
      ColumnField("v", ColumnKind.Decimal(precision, 2)),
    )

  "a Parquet file" should "hold every digit and the kind decimal(38, 2)" in
    withFile("sums.parquet") { path =>
      ParquetWriter.write(grouped(), path)
      duck(s"read_parquet('$path')") shouldBe written
      val read = ParquetReader.read(path, kinds(38)).collect().toVector.map(_.cells)
      val expected = sums.zipWithIndex.map { case (value, row) =>
        val narrow = value.unscaledValue().abs().compareTo(BigInteger.TEN.pow(18)) < 0
        val cell =
          if narrow then Cell.Decimal(38, 2, value.unscaledValue().longValue())
          else Cell.WideDecimal(38, 2, value.unscaledValue())
        Vector(Cell.Int32(row), cell)
      } :+ Vector(Cell.Int32(3), Cell.Null)
      read shouldBe expected
    }

  it should "round-trip a sum that is cast to 18 digits" in withFile("short.parquet") { path =>
    val short = summed(
      "select g, cast(s as decimal(18,2)) as v " +
        "from (select g, sum(d) as s from t where g > 1 group by g) x order by g",
    )
    ParquetWriter.write(short, path)
    ParquetReader.read(path, kinds(18)).collect().toVector.map(_.cells) shouldBe
      Vector(Vector(Cell.Int32(2), Cell.Decimal(18, 2, 125L)), Vector(Cell.Int32(3), Cell.Null))
  }

  "a spill file" should "keep both words of a long value and the short form of the others" in {
    val directory = Files.createTempDirectory("scarlet-wide-decimal-spill")
    val store = SpillStore.open(directory)
    try
      val long = Decimal128.build(38, 2, 4)(row => sums.lift(row).map(_.unscaledValue).orNull)
      val short = DecimalColumn.of(38, 2, Array(1L, -2L, 0L, 4L), Validity.allValid(4), 4)
      val kind = LogicalType.Decimal(38, 2)
      val batch = new ColumnBatch(Vector(kind, kind), Vector(long, short), 4)
      val fields = Vector("long", "short").map(ColumnField(_, ColumnKind.Decimal(38, 2)))
      def cells(found: ColumnBatch): Vector[Cell] =
        Vector.tabulate(8)(at => WideBatch.cellAt(found, fields, at / 4, at % 4))
      val read = store.write(Vector(batch)).read().flatMap(cells)
      read shouldBe cells(batch)
      read.lift(1) shouldBe sums.lift(1).map(sum => Cell.WideDecimal(38, 2, sum.unscaledValue))
      read.lift(5) shouldBe Some(Cell.Decimal(38, 2, -2L))
    finally
      store.close()
      val _ = Files.deleteIfExists(directory)
  }
