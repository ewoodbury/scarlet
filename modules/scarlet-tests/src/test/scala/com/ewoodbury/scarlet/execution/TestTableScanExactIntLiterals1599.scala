package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.parquet.{ParquetCountingSource, ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * An integer literal beside a long or decimal column is widened to the column's kind for a scan
 * predicate. An `OR` of such comparisons moves into the scan, and the computed columns that fed it
 * leave the plan. Every statement returns the same rows from a Parquet scan and in memory, where
 * the filter stays above the scan.
 */
class TestTableScanExactIntLiterals1599 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val Rows = 4000

  private def present(every: Int): Array[Boolean] =
    Array.tabulate(Rows)(_ % every != 0)

  private def data: Dataset[Row] = Dataset.fromColumns(
    Vector(
      Column.int32("id", Array.range(0, Rows)),
      Column.nullableInt64("big", Array.tabulate(Rows)(_ * 3L), present(11)),
      Column.nullableDecimal("cost", 9, 2, Array.tabulate(Rows)(_ % 300 * 25L), present(7)),
      Column.nullableUtf8("note", Array.tabulate(Rows)(row => s"n${row % 10}"), present(5)),
      Column.nullableInt32("few", Array.tabulate(Rows)(_ % 50), present(9)),
    ),
  )

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("big", ColumnKind.Int64),
    ColumnField("cost", ColumnKind.Decimal(9, 2)),
    ColumnField("note", ColumnKind.Utf8),
    ColumnField("few", ColumnKind.Int32),
  )

  private type Tables = Map[String, Dataset[Row]]

  private def withTables(body: (Tables, Tables, Path) => Unit): Unit =
    val dir = Files.createTempDirectory("scan-int-literals")
    val memory = Map("l" -> data)
    val path: Path = dir.resolve("l.parquet")
    try
      ParquetWriter.write(memory("l"), path, rowGroupRows = 1300)
      val stored = Map("l" -> Dataset.fromSource(ParquetReader.source(path, schema)))
      body(stored, memory, path)
    finally
      val _ = Files.deleteIfExists(path)
      val _ = Files.deleteIfExists(dir)

  private def sorted(found: Iterable[Row]): Vector[String] =
    found.iterator.map(row => row.cells.mkString("|")).toVector.sorted

  private def rows(sql: String, tables: Tables): Vector[String] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(found) => sorted(found.collect())
      case QueryResult.Value(value, _) => Vector(String.valueOf(value))

  private val statements = Vector(
    "select id from l where big < 30 or cost > 2",
    "select id from l where (big = 12 or cost = -0.5) and id < 2000",
    "select id from l where cost < 2 or cost is null",
    "select id from l where cost = 1 or few = 3",
    "select id from l where big = 0 or cost = 0 or note = 'n4'",
    "select id from l where big >= 9 and (cost <= 1 or note like 'n%')",
    "select count(*) as n from l where big > 30 or cost <= 1 or note like 'n%'",
    "select id from l where few = 2147483648 or big = 6",
    "select id from l where cost = 99999 or big = 6",
    "select few, count(*) as n from l where big = 9 or cost = 2.5 group by few",
  )

  "a scan" should "match an in-memory filter for ORs with integer literals on long and decimal columns" in
    withTables { (stored, memory, _) =>
      statements.foreach { sql =>
        withClue(sql)(rows(sql, stored) shouldBe rows(sql, memory))
      }
    }

  it should "move an OR with a widened integer literal into the scan predicate" in
    withTables { (stored, _, _) =>
      val plan = Sql.explain("select count(*) as n from l where cost < 2 or id = 3", stored)
      plan should include("predicates: (cost < 200 scale 2 OR id = 3)")
      plan should not include "WideFilter"
      val rowsPlan = Sql.explain("select id from l where big = 12 or cost < 2", stored)
      rowsPlan should include("predicates: (big = 12 OR cost < 200 scale 2)")
      rowsPlan should not include "WideFilter"
      rowsPlan should include("projection: id")
    }

  it should "leave the filter above the scan when the literal does not fit the column" in
    withTables { (stored, _, _) =>
      val plan = Sql.explain("select id from l where few = 2147483648 or big = 6", stored)
      plan should include("projection: id, big, few")
    }

  it should "skip a row group no OR branch can match" in
    withTables { (_, _, path) =>
      val seen = new java.util.concurrent.atomic.AtomicIntegerArray(4)
      val counting = Dataset.fromSource(
        ParquetCountingSource(
          path,
          schema,
          (group, _) => {
            val _ = seen.incrementAndGet(group)
          },
        ),
      )
      val counted =
        Sql.run("select count(*) as n from l where big < 30 or cost = 99999", Map("l" -> counting))
      counted match
        case QueryResult.Value(value, _) => value shouldBe Some(9L)
        case other => fail(s"expected a value, got $other")
      seen.get(0) should be > 0
      seen.get(1) shouldBe 0
      seen.get(2) shouldBe 0
    }
