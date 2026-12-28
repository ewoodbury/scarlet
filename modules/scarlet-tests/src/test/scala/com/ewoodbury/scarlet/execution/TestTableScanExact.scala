package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * A Parquet scan applies plain filters itself, so the plan above it drops them and the columns
 * only they read. Every statement here also runs over the same rows in memory, where the filter
 * stays in the plan, and must return the same rows.
 */
class TestTableScanExact extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val Rows = 9000

  private def present(rows: Int, every: Int): Array[Boolean] =
    Array.tabulate(rows)(_ % every != 0)

  private def text(row: Int): String = row % 5 match
    case 0 => s"special $row requests"
    case 1 => s"requests then special $row"
    case 2 => s"café special $row requests"
    case 3 => ""
    case _ => s"plain $row"

  private def left: Dataset[Row] = Dataset.fromColumns(
    Vector(
      Column.int32("id", Array.range(0, Rows)),
      Column.nullableUtf8("note", Array.tabulate(Rows)(text), present(Rows, 7)),
      Column.nullableInt64("big", Array.tabulate(Rows)(_ * 3L), present(Rows, 11)),
      Column.nullableFloat64(
        "ratio",
        Array.tabulate(Rows)(row => if row % 17 == 0 then Double.NaN else row / 4.0),
        present(Rows, 13),
      ),
      Column.utf8("code", Array.tabulate(Rows)(row => s"c${row % 6}")),
    ),
  )

  private def right: Dataset[Row] = Dataset.fromColumns(
    Vector(
      Column.int32("rid", Array.tabulate(600)(_ * 5)),
      Column.nullableUtf8("tag", Array.tabulate(600)(row => s"t${row % 9}"), present(600, 4)),
    ),
  )

  private type Tables = Map[String, Dataset[Row]]

  private def withTables(body: (Tables, Tables) => Unit): Unit =
    val dir = Files.createTempDirectory("scan-exact")
    val memory = Map("l" -> left, "r" -> right)
    def file(name: String): Path = dir.resolve(s"$name.parquet")
    try
      val stored = memory.map { (name, rows) =>
        ParquetWriter.write(rows, file(name), rowGroupRows = 2500)
        name -> Dataset.fromSource(ParquetReader.source(file(name), schemas(name)))
      }
      body(stored, memory)
    finally
      memory.keys.foreach(name => Files.deleteIfExists(file(name)))
      val _ = Files.deleteIfExists(dir)

  private val schemas = Map(
    "l" -> Vector(
      ColumnField("id", ColumnKind.Int32),
      ColumnField("note", ColumnKind.Utf8),
      ColumnField("big", ColumnKind.Int64),
      ColumnField("ratio", ColumnKind.Float64),
      ColumnField("code", ColumnKind.Utf8),
    ),
    "r" -> Vector(ColumnField("rid", ColumnKind.Int32), ColumnField("tag", ColumnKind.Utf8)),
  )

  private def sorted(found: Iterable[Row]): Vector[String] =
    found.iterator.map(row => row.cells.mkString("|")).toVector.sorted

  private def rows(sql: String, tables: Tables): Vector[String] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(found) => sorted(found.collect())
      case QueryResult.Value(value, _) => Vector(String.valueOf(value))

  private val statements = Vector(
    "select id from l where note not like '%special%requests%'",
    "select id, note from l where note not like '%special%' and id > 100",
    "select id from l where note like '%é%' or note like 'plain%'",
    "select count(*) as n from l where note not like '%special%'",
    "select code, count(*) as n, sum(big) as s from l where note <> '' and big >= 300 group by code",
    "select id from l where note is null and big is not null",
    "select id from l where ratio > 100.0 and code = 'c1'",
    "select id from l where code <> 'c1' and id % 3 = 1 and big < 9000",
    "select id from l where note >= 'q' or big < 30",
    "select id, tag from l left join r on id = rid where note not like '%plain%' and code = 'c2'",
    "select id, tag from l left join r on id = rid where tag is null and id < 200",
    "select id, tag from l left join (select * from r where tag not like '%3%') as s on id = rid",
    "select id from l join r on id = rid where tag like '%1%' and note not like '%requests%'",
    "select distinct code from l where id >= 7 and id < 10",
    "select id from (select id, code from l limit 50) as t where code = 'c1'",
    "select id from l where id < 5 union all select rid from r where tag = 't2'",
    "select id from l where big = 12 or (id > 8990 and code = 'c3')",
  )

  "a filter a scan applies" should "keep the same rows as the filter in the plan" in
    withTables { (stored, memory) =>
      statements.foreach { sql =>
        withClue(sql)(rows(sql, stored) shouldBe rows(sql, memory))
      }
    }

  it should "leave its column out of the projection" in withTables { (stored, _) =>
    val plan = Sql.explain("select id from l where note not like '%special%'", stored)
    plan should include("projection: id")
    plan should not include "projection: id, note"
    plan should include("predicates: note NOT LIKE '%special%'")
  }

  it should "stay in the plan for a floating point column" in withTables { (stored, _) =>
    Sql.explain("select id from l where ratio > 1.0", stored) should
      include("projection: id, ratio")
  }

  it should "stay in the plan when a row limit makes the scan return every row" in
    withTables { (stored, memory) =>
      val sql = "select id from l where note not like '%special%'"
      val limited = QueryOptions(maxInputRows = Some(Rows.toLong))
      def run(tables: Tables): Vector[String] =
        Sql.run(sql, tables) match
          case QueryResult.Rows(found) => sorted(found.collect(limited))
          case QueryResult.Value(_, _) => fail("expected rows")
      run(stored) shouldBe run(memory)
    }
