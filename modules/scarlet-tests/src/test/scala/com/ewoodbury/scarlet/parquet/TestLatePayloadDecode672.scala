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
 * Assignment 672: payload columns decode only the surviving rows when fewer than 90% survive, and
 * pages with no survivors are not decompressed. The lazy Parquet scan takes that path; the same
 * query over the fully read in-memory table does not. Both must return the same rows.
 */
class TestLatePayloadDecode672 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val n = 20000

  private def comparable(result: QueryResult): Vector[Vector[Cell]] = result match
    case QueryResult.Rows(rows) => rows.collect().map(_.cells).toVector
    case QueryResult.Value(Some(value), _) => Vector(Vector(Cell.Int64(value)))
    case QueryResult.Value(None, _) => Vector(Vector(Cell.Null))

  private def withTempPath(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-late-672")
    val file = dir.resolve("data.parquet")
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  private def present(i: Int, m: Int): Boolean = i % m != 0

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("k", ColumnKind.Int32),
    ColumnField("dict", ColumnKind.Utf8),
    ColumnField("plain", ColumnKind.Utf8),
    ColumnField("l", ColumnKind.Int64),
    ColumnField("f", ColumnKind.Float64),
    ColumnField("dec", ColumnKind.Decimal(12, 2)),
    ColumnField("b", ColumnKind.Bool),
    ColumnField("day", ColumnKind.Date),
  )

  private val columns = Vector(
    WideInput.ints("id", Array.tabulate(n)(identity)),
    WideInput.ints("k", Array.tabulate(n)(i => i % 1000)),
    WideInput.strings("dict", Array.tabulate(n)(i => "d" + (i % 7))),
    WideInput
      .strings("plain", Array.tabulate(n)(i => "plain text value " + i + "-" + (i * 31 % 997))),
    WideInput.longs("l", Array.tabulate(n)(i => i.toLong * 1000003L - 7L)),
    WideInput.doubles("f", Array.tabulate(n)(i => i / 8.0)),
    WideInput.decimals("dec", 12, 2, Array.tabulate(n)(i => (i * 13 % 100000).toLong)),
    WideInput.bools("b", Array.tabulate(n)(i => i % 3 == 0)),
    WideInput.dates("day", Array.tabulate(n)(i => 18000 + i % 365)),
  )

  private val nullSchema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("k", ColumnKind.Int32),
    ColumnField("nd", ColumnKind.Utf8),
    ColumnField("ns", ColumnKind.Utf8),
    ColumnField("nl", ColumnKind.Int64),
  )

  private val nullColumns = Vector(
    WideInput.ints("id", Array.tabulate(n)(identity)),
    WideInput.ints("k", Array.tabulate(n)(i => i % 1000)),
    WideInput.nullableStrings(
      "nd",
      Array.tabulate(n)(i => "d" + (i % 5)),
      Array.tabulate(n)(present(_, 4)),
    ),
    WideInput.nullableStrings(
      "ns",
      Array.tabulate(n)(i => "nullable string " + i),
      Array.tabulate(n)(present(_, 3)),
    ),
    WideInput.nullableLongs(
      "nl",
      Array.tabulate(n)(i => -i.toLong * 17L),
      Array.tabulate(n)(present(_, 6)),
    ),
  )

  private val queries = Vector(
    // Few survivors: the sparse path, across page boundaries.
    "select * from t where k = 5 order by id",
    "select id, dict, plain, l, f, dec, b, day from t where k < 20 and k >= 10 order by id",
    "select plain, dict from t where id > 19990 order by id",
    "select dict, l from t where id < 3 order by id",
    "select * from t where k = 5 and dict = 'd5' order by id",
    "select count(*) from t where k between 100 and 150",
    "select dict, count(*) as c, sum(l) as s from t where k < 50 group by dict order by dict",
    // No survivors at all.
    "select * from t where k = 5000 order by id",
    "select plain from t where id > 100000 order by id",
    // Most rows survive: the full decode path.
    "select * from t where k >= 50 order by id",
    "select plain, dec from t where k <> 7 order by id",
    // Nulls in payload columns.
    "select id, nd, ns, nl from tn where k < 30 order by id",
    "select id, nd, ns, nl from tn where k < 30 and nd is null order by id",
    "select ns, nl from tn where k >= 900 order by id",
    "select id, nd from tn where ns is null and k < 100 order by id",
  )

  "late payload decode" should "match the in-memory result for sparse, empty, and dense filters" in {
    withTempPath { path =>
      withTempPath { nullPath =>
        ParquetWriter.write(DatasetPlans.ofColumns(columns, 1), path, rowGroupRows = 6000)
        ParquetWriter.write(DatasetPlans.ofColumns(nullColumns, 1), nullPath, rowGroupRows = 6000)
        val lazyTables: Map[String, Dataset[Row]] = Map(
          "t" -> Dataset.fromSource(ParquetReader.source(path, schema)),
          "tn" -> Dataset.fromSource(ParquetReader.source(nullPath, nullSchema)),
        )
        val eagerTables: Map[String, Dataset[Row]] = Map(
          "t" -> ParquetReader.read(path, schema),
          "tn" -> ParquetReader.read(nullPath, nullSchema),
        )
        queries.foreach { sql =>
          withClue(sql) {
            comparable(Sql.run(sql, lazyTables)) shouldBe comparable(Sql.run(sql, eagerTables))
          }
        }
      }
    }
  }
