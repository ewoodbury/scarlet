package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline
import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.columnar.internal.WideBatch
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Queries on tables that are so long that a stage reads them in pieces. */
class TestSqlSplitTables extends AnyFlatSpec with Matchers:

  private val rows = 300000

  private def longs(count: Int): Dataset[Row] =
    Dataset.fromColumns(
      Vector(
        Column.int64("k", Array.tabulate(count)(_.toLong)),
        Column.int64("v", Array.tabulate(count)(row => -row.toLong)),
      ),
    )

  private def run(sql: String, table: Dataset[Row]): Vector[Vector[Cell]] =
    ExecutionModuleSupport.initialize()
    Sql.run(sql, Map("t" -> table)) match
      case QueryResult.Rows(found) => found.collect().map(_.cells).toVector
      case other => fail(s"not rows: $other")

  "steps that only choose columns" should "run once on a piece of a batch" in {
    val fields = Vector(ColumnField("k", ColumnKind.Int64), ColumnField("v", ColumnKind.Int64))
    val table = longs(100).collect().toVector
    val batch = WideBatch.encode(WidePack.columns(table, fields))
    val swap = Step.Project(Vector((1, "a"), (0, "b")))
    val last = Step.Project(Vector((1, "c")))
    val (names, swapped) = NarrowPipeline.run(fields, batch, Vector(swap), 10, 20)
    names.map(_.name) shouldBe Vector("a", "b")
    WideBatch.decode(swapped, names).map(_.cells) shouldBe
      Vector.tabulate(10)(row => Vector(Cell.Int64(-10L - row), Cell.Int64(10L + row)))
    val (one, single) = NarrowPipeline.run(fields, batch, Vector(swap, last), 10, 20)
    one.map(_.name) shouldBe Vector("c")
    WideBatch.decode(single, one).map(_.cells) shouldBe
      Vector.tabulate(10)(row => Vector(Cell.Int64(10L + row)))
  }

  "a select that swaps columns" should "swap them once" in {
    val got = run("select v, k from t", longs(rows))
    got.size shouldBe rows
    got.zipWithIndex.count((cells, row) =>
      cells != Vector(Cell.Int64(-row.toLong), Cell.Int64(row.toLong)),
    ) shouldBe 0
  }

  "a HAVING total over many groups" should "keep the groups that exceed it" in {
    val table = Dataset.fromColumns(
      Vector(
        Column.int64("k", Array.tabulate(rows)(_.toLong)),
        Column.decimal("d", 12, 2, Array.tabulate(rows)(_.toLong)),
      ),
    )
    val sql = "select k, sum(d) as s from t group by k " +
      "having sum(d) > (select sum(d) * 0.000005 from t) order by s desc"
    val least = rows.toLong * (rows - 1) / 2 * 0.000005
    val got = run(sql, table).map(_.headOption)
    got shouldBe (rows - 1 to 0 by -1).iterator
      .takeWhile(_.toDouble > least)
      .map(k => Some(Cell.Int64(k.toLong)))
      .toVector
  }
