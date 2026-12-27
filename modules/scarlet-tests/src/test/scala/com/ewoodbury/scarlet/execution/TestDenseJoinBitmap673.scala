package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.columnar.internal.RuntimeFilter
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 673: dense integer join keys use an exact bitmap instead of a Bloom filter, and
 * column-to-column compares stay active beside a join filter. Each join over lazy Parquet sources
 * is compared with the same join over the fully read in-memory tables.
 */
final class TestDenseJoinBitmap673
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycleNoClear:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    RuntimeFilter.resetForTest()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 1024,
        threadPoolSize = 2,
        defaultPartitions = 2,
        broadcastJoinThreshold = 0L,
        spillEnabled = false,
      ),
    )

  private val n = 20000

  private def rowsOf(result: QueryResult): Vector[Vector[Cell]] = result match
    case QueryResult.Rows(rows) => rows.collect().map(_.cells).toVector
    case QueryResult.Value(Some(value), _) => Vector(Vector(Cell.Int64(value)))
    case QueryResult.Value(None, _) => Vector(Vector(Cell.Null))

  private def sorted(rows: Vector[Vector[Cell]]): Vector[String] = rows.map(_.toString).sorted

  private def withDir(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-bitmap-673")
    try body(dir)
    finally
      Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(Files.deleteIfExists(_))

  private def write(dir: Path, name: String, columns: Vector[WideInput]): Path =
    val path = dir.resolve(name + ".parquet")
    ParquetWriter.write(DatasetPlans.ofColumns(columns, 1), path, rowGroupRows = 5000)
    path

  private def present(i: Int, m: Int): Boolean = i % m != 0

  "dense join bitmap" should "match in-memory joins for negative, sparse, null, and compared keys" in {
    withDir { dir =>
      // Probe keys span negatives and positives; build keys are a dense subset with nulls.
      val p = write(
        dir,
        "p",
        Vector(
          WideInput.nullableInts(
            "pk",
            Array.tabulate(n)(i => i - 10000),
            Array.tabulate(n)(present(_, 9)),
          ),
          WideInput.ints("pv", Array.tabulate(n)(i => i % 50)),
          WideInput.ints("pq", Array.tabulate(n)(i => (i * 7) % 50)),
          WideInput.nullableLongs(
            "pl",
            Array.tabulate(n)(i => (i - 10000).toLong * 3L),
            Array.tabulate(n)(present(_, 8)),
          ),
          WideInput.dates("pd", Array.tabulate(n)(i => 19000 + (i % 400) - 200)),
        ),
      )
      val b = write(
        dir,
        "b",
        Vector(
          WideInput.nullableInts(
            "bk",
            Array.tabulate(300)(i => i * 3 - 400),
            Array.tabulate(300)(present(_, 10)),
          ),
          WideInput.ints("bv", Array.tabulate(300)(i => i % 50)),
          WideInput.longs("bl", Array.tabulate(300)(i => (i * 3 - 400).toLong * 3L)),
          WideInput.dates("bd", Array.tabulate(300)(i => 19000 + (i % 40) - 20)),
        ),
      )
      // Sparse build range: keys far apart, so the bitmap falls back to the Bloom filter.
      val s = write(
        dir,
        "s",
        Vector(
          WideInput.longs("sk", Array.tabulate(50)(i => i.toLong * 5000000000L - 100000000000L)),
          WideInput.ints("sv", Array.tabulate(50)(identity)),
        ),
      )
      val ps = write(
        dir,
        "ps",
        Vector(
          WideInput.longs("pk", Array.tabulate(n)(i => (i - 10000).toLong * 1000000L)),
          WideInput.ints("pv", Array.tabulate(n)(identity)),
        ),
      )
      def schema(path: Path, fields: Vector[ColumnField]) = ParquetReader.source(path, fields)
      val pSchema = Vector(
        ColumnField("pk", ColumnKind.Int32),
        ColumnField("pv", ColumnKind.Int32),
        ColumnField("pq", ColumnKind.Int32),
        ColumnField("pl", ColumnKind.Int64),
        ColumnField("pd", ColumnKind.Date),
      )
      val bSchema = Vector(
        ColumnField("bk", ColumnKind.Int32),
        ColumnField("bv", ColumnKind.Int32),
        ColumnField("bl", ColumnKind.Int64),
        ColumnField("bd", ColumnKind.Date),
      )
      val sSchema =
        Vector(ColumnField("sk", ColumnKind.Int64), ColumnField("sv", ColumnKind.Int32))
      val psSchema =
        Vector(ColumnField("pk", ColumnKind.Int64), ColumnField("pv", ColumnKind.Int32))
      val lazyTables: Map[String, Dataset[Row]] = Map(
        "p" -> Dataset.fromSource(schema(p, pSchema)),
        "b" -> Dataset.fromSource(schema(b, bSchema)),
        "s" -> Dataset.fromSource(schema(s, sSchema)),
        "ps" -> Dataset.fromSource(schema(ps, psSchema)),
      )
      val eagerTables: Map[String, Dataset[Row]] = Map(
        "p" -> ParquetReader.read(p, pSchema),
        "b" -> ParquetReader.read(b, bSchema),
        "s" -> ParquetReader.read(s, sSchema),
        "ps" -> ParquetReader.read(ps, psSchema),
      )
      val queries = Vector(
        "select p.pk, b.bv from p join b on p.pk = b.bk",
        "select p.pk, p.pv, b.bv from p join b on p.pk = b.bk where p.pv < 10",
        "select p.pk, b.bv from p join b on p.pk = b.bk where p.pv < p.pq",
        "select count(*) from p join b on p.pk = b.bk where p.pq >= p.pv",
        "select p.pd, b.bv from p join b on p.pd = b.bd",
        "select p.pk, b.bv from p left join b on p.pk = b.bk",
        "select ps.pk, s.sv from ps join s on ps.pk = s.sk",
        "select ps.pk, s.sv from ps join s on ps.pk = s.sk where ps.pv < 100",
      )
      queries.foreach { sql =>
        withClue(sql) {
          sorted(rowsOf(Sql.run(sql, lazyTables))) shouldBe sorted(
            rowsOf(Sql.run(sql, eagerTables)),
          )
        }
      }
      RuntimeFilter.filtersBuiltForTest should be >= 1
    }
  }
