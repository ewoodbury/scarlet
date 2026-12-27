package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 671: range filters on primitives, several bounds on one column in one pass. The lazy
 * Parquet scan pushes these predicates down; the eager in-memory table evaluates them as a filter.
 * Both must return the same rows, including boundary values, mixed decimal scales, and nulls.
 */
class TestPrimitiveRangeFilters671 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val n = 400
  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("i", ColumnKind.Int32),
    ColumnField("l", ColumnKind.Int64),
    ColumnField("d", ColumnKind.Date),
    ColumnField("ts", ColumnKind.Timestamp),
    ColumnField("dec", ColumnKind.Decimal(18, 2)),
    ColumnField("s", ColumnKind.Utf8),
  )

  private def present(i: Int): Boolean = i % 7 != 3

  private val columns = Vector(
    WideInput.ints("id", Array.tabulate(n)(identity)),
    WideInput.nullableInts(
      "i",
      Array.tabulate(n)(i =>
        if i % 11 == 0 then Int.MaxValue else if i % 13 == 0 then Int.MinValue else i - 200,
      ),
      Array.tabulate(n)(present),
    ),
    WideInput.nullableLongs(
      "l",
      Array.tabulate(n)(i =>
        if i % 11 == 0 then Long.MaxValue
        else if i % 13 == 0 then Long.MinValue
        else (i - 200).toLong * 1000000007L,
      ),
      Array.tabulate(n)(i => i % 5 != 1),
    ),
    WideInput.nullableDates(
      "d",
      Array.tabulate(n)(i => 19000 + (i % 50) - 25),
      Array.tabulate(n)(present),
    ),
    WideInput.nullableTimestamps(
      "ts",
      Array.tabulate(n)(i => 1700000000000000L + (i % 40) * 1000L),
      Array.tabulate(n)(present),
    ),
    WideInput.nullableDecimals(
      "dec",
      18,
      2,
      Array.tabulate(n)(i => if i % 17 == 0 then Long.MaxValue / 100 else (i - 200).toLong * 25L),
      Array.tabulate(n)(i => i % 6 != 2),
    ),
    WideInput.strings("s", Array.tabulate(n)(i => "s" + (i % 9))),
  )

  private def comparable(result: QueryResult): Vector[Vector[Cell]] = result match
    case QueryResult.Rows(rows) => rows.collect().map(_.cells).toVector
    case QueryResult.Value(Some(value), _) => Vector(Vector(Cell.Int64(value)))
    case QueryResult.Value(None, _) => Vector(Vector(Cell.Null))

  private def withTempPath(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-range-671")
    val file = dir.resolve("data.parquet")
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  private val queries = Vector(
    "select id from t where i >= -200 and i < 2147483647 order by id",
    "select id from t where i > 2147483646 or i = -2147483648 order by id",
    "select id from t where i <= -2147483648 order by id",
    "select id from t where i > -5 and i < 5 and i <> 0 order by id",
    "select id from t where i >= 0 and i <= 0 order by id",
    "select id from t where i > 10 and i < 10 order by id",
    "select id, i from t where i between -3 and 3 and l > -100000000000 order by id",
    "select id from t where l >= -9223372036854775807 and l < 9223372036854775807 order by id",
    "select id from t where l > 9223372036854775806 order by id",
    "select id from t where d >= date '2022-01-01' and d < date '2022-01-20' order by id",
    "select id from t where d > date '2021-12-20' and d <= date '2022-01-05' and s <> 's3' order by id",
    "select id from t where ts >= timestamp '2023-11-14 22:13:20' and ts < timestamp '2023-11-14 22:13:40' order by id",
    "select id, dec from t where dec >= 1.5 and dec < 20 order by id",
    "select id, dec from t where dec > 1.50 and dec <= 20.000 order by id",
    "select id, dec from t where dec >= 1.555 order by id",
    "select id, dec from t where dec < -1.555 and dec > -30.5 order by id",
    "select id, dec from t where dec = 2.5 or dec = -2.50 order by id",
    "select id from t where dec > 0.001 and i < 100 and d <= date '2022-01-10' order by id",
    "select id from t where i is null or dec is null order by id",
    "select id from t where not (i > 0 and i < 50) order by id",
    "select id from t where (i > 0 and s = 's1') or (dec < 0 and l >= 0) order by id",
    "select count(*) from t where i >= -10 and i <= 10 and dec >= -1 and dec <= 1",
  )

  "primitive range filters" should "match the in-memory filter on boundaries, mixed scales, and nulls" in {
    withTempPath { path =>
      val data = DatasetPlans.ofColumns(columns, 1)
      ParquetWriter.write(data, path, rowGroupRows = 150)
      val lazyTables: Map[String, Dataset[Row]] =
        Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))
      val eagerTables: Map[String, Dataset[Row]] = Map("t" -> ParquetReader.read(path, schema))
      queries.foreach { sql =>
        withClue(sql) {
          comparable(Sql.run(sql, lazyTables)) shouldBe comparable(Sql.run(sql, eagerTables))
        }
      }
    }
  }
