package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, QueryOptions, Row}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** A group that does not fit the spill budget gives the same groups through files. */
class TestGroupSpill extends AnyFlatSpec with Matchers:

  private val rows = 200000

  private val fields = Vector(
    ColumnField("id", ColumnKind.Int64),
    ColumnField("near", ColumnKind.Int32),
    ColumnField("few", ColumnKind.Int32),
    ColumnField("url", ColumnKind.Utf8),
    ColumnField("v", ColumnKind.Int64),
  )

  private def withFile[A](body: (Path, Path) => A): A =
    ExecutionModuleSupport.initialize()
    val path = Files.createTempFile("scarlet-group-spill", ".parquet")
    val spills = Files.createTempDirectory("scarlet-group-spill")
    val before = EngineConfig.get
    try
      val data = Dataset.fromColumns(
        Vector(
          Column.int64("id", Array.tabulate(rows)(i => (i * 7919L) % 150000L - 75000L)),
          Column.int32("near", Array.tabulate(rows)(_ / 40)),
          Column.int32("few", Array.tabulate(rows)(_ % 3)),
          Column.nullableUtf8(
            "url",
            Array.tabulate(rows)(i => s"https://example.org/é/${(i * 31L) % 60000L}"),
            Array.tabulate(rows)(_ % 11 != 0),
          ),
          Column.int64("v", Array.tabulate(rows)(_.toLong)),
        ),
      )
      ParquetWriter.write(data, path, rowGroupRows = 25000)
      body(path, spills)
    finally
      EngineConfig.set(before)
      val _ = Files.deleteIfExists(path)
      val _ = Files.deleteIfExists(spills)

  /** The groups, and how many rows held them. */
  private def answer(path: Path, sql: String): (Int, Set[Row]) =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path, fields)))) match
      case QueryResult.Rows(found) =>
        val groups = found.collect()
        (groups.size, groups.toSet)
      case other => fail(s"not rows: $other")

  private val queries = Vector(
    "SELECT id, COUNT(*), SUM(v), MIN(v), MAX(v) FROM t GROUP BY id",
    "SELECT url, COUNT(*), MAX(v) FROM t GROUP BY url",
    "SELECT url, id, COUNT(*), MIN(url) FROM t GROUP BY url, id",
    "SELECT near, COUNT(*), SUM(id) FROM t GROUP BY near",
    "SELECT few, COUNT(*), SUM(v) FROM t GROUP BY few",
    // Most groups are dropped, and in the second one all of them.
    "SELECT id, COUNT(*), SUM(v) FROM t GROUP BY id HAVING SUM(v) > 300000",
    "SELECT url, COUNT(*) FROM t GROUP BY url HAVING COUNT(*) > 1000000",
    // Not over a scan, so these take the rows of a join and of another group.
    "SELECT a.url, COUNT(*), MAX(b.v) FROM t a JOIN t b ON a.v = b.v GROUP BY a.url",
    "SELECT n, COUNT(*) FROM (SELECT id, url, COUNT(*) AS n FROM t GROUP BY id, url) x GROUP BY n",
    "SELECT DISTINCT id, few FROM t WHERE v % 7 <> 1",
  )

  "a group of a scan" should "give the same groups when it spills" in withFile { (path, spills) =>
    val base = EngineConfig.get.copy(threadPoolSize = 4, spillDirectory = spills.toString)
    val wanted = queries.map { sql =>
      EngineConfig.set(base)
      answer(path, sql)
    }
    Vector(64L << 10, 1L << 20).foreach { budget =>
      EngineConfig.set(base.copy(spillEnabled = true, spillBudgetBytes = budget))
      queries.zip(wanted).foreach((sql, want) => answer(path, sql) shouldBe want)
      SpillStore.listForTest(spills) shouldBe empty
    }
  }

  it should "count each group once while its own groups fill the memory" in withFile {
    (path, spills) =>
      EngineConfig.set(
        EngineConfig.get.copy(
          threadPoolSize = 4,
          spillEnabled = true,
          spillBudgetBytes = 8L << 20,
          spillDirectory = spills.toString,
        ),
      )
      // Each row is a group, and the groups take most of the smaller limits.
      val sql =
        """SELECT COUNT(*) AS c, SUM(s) AS s, SUM(m) AS m FROM (SELECT id, v, COUNT(*) AS n,
          |SUM(near) AS s, MIN(few) AS f, MAX(v) AS m FROM t GROUP BY id, v) x GROUP BY n""".stripMargin
      Vector(10L, 12L, 15L).foreach { limit =>
        val t = Dataset.fromSource(ParquetReader.source(path, fields))
        val found = Sql.run(sql, Map("t" -> t)) match
          case QueryResult.Rows(found) =>
            found.collect(QueryOptions(memoryLimitBytes = Some(limit << 20))).toVector
          case other => fail(s"not rows: $other")
        val all = 0L until rows.toLong
        found.map(_.cells) shouldBe Vector(
          Vector(rows.toLong, all.map(_ / 40).sum, all.sum).map(Cell.Int64(_)),
        )
        SpillStore.listForTest(spills) shouldBe empty
      }
  }

  "a spill file" should "keep only the texts its rows use" in {
    val spills = Files.createTempDirectory("scarlet-packed")
    try
      SpillStore.withSpill(spills) { store =>
        // Half of a surrogate pair has no UTF-8 form, so these stay strings.
        val texts = Vector.tabulate(1000)(i => if i % 5 == 0 then None else Some(s"text-$i-é"))
        Vector(texts, None +: Some("\ud800") +: texts.drop(2)).foreach { given0 =>
          val all = DictUtf8Column.fromNullable(given0)
          val few = DictUtf8Column.of(
            all.texts,
            all.codes.take(10),
            Validity.pack(10, row => all.isValid(row)),
            10,
          )
          val writer = store.openPacked(Vector(LogicalType.Utf8Dict))
          writer.write(new ColumnBatch(Vector(LogicalType.Utf8Dict), Vector(few), 10))
          val file = writer.finish().getOrElse(fail("nothing was written"))
          file.size should be < 1000L
          val back = file.read().flatMap { batch =>
            batch.columns.collect { case column: DictUtf8Column =>
              Vector.tabulate(batch.length)(row =>
                Option.when(column.isValid(row))(column.texts(column.codes(row))),
              )
            }
          }
          back.flatten shouldBe given0.take(10)
        }
      }
    finally
      val _ = Files.deleteIfExists(spills)
  }
