package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicReference

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Rows a statement keeps to read twice hold only the table columns the statement names. */
final class TestSharedColumns extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private type Asked = AtomicReference[Vector[(String, Set[String])]]

  private val rows = 60

  /** `<p>key`, `<p>part`, `<p>qty`, and a `<p>note` no query here should read by accident. */
  private def values(prefix: String): Vector[(String, Array[Int])] = Vector(
    prefix + "key" -> Array.tabulate(rows)(_ % 12),
    prefix + "part" -> Array.tabulate(rows)(_ % 7),
    prefix + "qty" -> Array.tabulate(rows)(row => row * 37 % 50),
    prefix + "note" -> Array.tabulate(rows)(row => row),
  )

  private def scanned(name: String, prefix: String, asked: Asked): Dataset[Row] =
    val columns = values(prefix)
    Dataset.fromSource(
      new TableSource:
        val schema: Vector[ColumnField] =
          columns.map((column, _) => ColumnField(column, ColumnKind.Int32))
        def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
          val _ = limit
          val names = projection.map(_.toVector).getOrElse(columns.map(_._1))
          val _ = asked.updateAndGet(_ :+ (name -> names.toSet))
          ColumnarCursor.of(
            Vector(
              Column.batch(names.flatMap { wanted =>
                columns.collect { case (`wanted`, cells) => Column.int32(wanted, cells) }
              }),
            ),
          ),
    )

  private def memory(prefix: String): Dataset[Row] =
    DatasetPlans.ofColumns(values(prefix).map(WideInput.ints(_, _)), 2)

  /** Runs `sql` over recording scans, checks it against every other path, and returns the asks. */
  private def reads(sql: String): Vector[(String, Set[String])] =
    val _ = duckPaths(sql, Map("l" -> memory("l_"), "p" -> memory("p_")))
    scans(sql)

  /** Runs `sql` over recording scans and over the same columns in memory. */
  private def scans(sql: String): Vector[(String, Set[String])] =
    val asked: Asked = new AtomicReference(Vector.empty)
    val found =
      Sql.run(sql, Map("l" -> scanned("l", "l_", asked), "p" -> scanned("p", "p_", asked)))
    val held = Map("l" -> memory("l_"), "p" -> memory("p_"))
    (found, Sql.run(sql, held)) match
      case (QueryResult.Rows(left), QueryResult.Rows(right)) =>
        assert(left.collect().map(_.cells) == right.collect().map(_.cells))
      case (QueryResult.Value(left, _), QueryResult.Value(right, _)) => assert(left == right)
      case _ => fail("the two inputs gave different result shapes")
    asked.get()

  private def notes(asked: Vector[(String, Set[String])]): Vector[String] =
    asked.flatMap(_._2).filter(_.endsWith("note"))

  "A correlated average over the outer rows" should "read only the named columns" in {
    val asked = reads("""select l_qty, count(*) as c from l, p
      |where l_part = p_key and p_qty > 5
      |and l_qty < (select 0.9 * avg(l_qty) from l where l_part = p_key)
      |group by l_qty order by l_qty""".stripMargin)
    assert(notes(asked).isEmpty)
    assert(asked.exists((table, names) => table == "l" && names == Set("l_part", "l_qty")))
  }

  "A correlated minimum" should "read only the named columns" in {
    val asked = reads("""select p_part, l_part, l_qty from l, p
      |where l_part = p_key and p_qty > 5
      |and l_qty = (select min(l_qty) from l where l_part = p_key)
      |order by p_part, l_part, l_qty""".stripMargin)
    assert(notes(asked).isEmpty)
  }

  "A CTE read twice" should "read only the named columns" in {
    val asked = reads("""with big as (select l_key, l_qty from l where l_qty > 10)
      |select a.l_key, count(*) as c from big a, big b where a.l_key = b.l_key
      |group by a.l_key order by a.l_key""".stripMargin)
    assert(notes(asked).isEmpty)
  }

  "A star over kept rows" should "return every column" in {
    val sql = """select * from l, p where l_part = p_key
      |and l_qty = (select min(l_qty) from l where l_part = p_key)
      |order by l_key, l_part, l_qty, l_note, p_part, p_qty, p_note""".stripMargin
    // `*` over a join leaves out the second key, where DuckDB keeps it.
    assert(notes(scans(sql)).nonEmpty)
    val kept = reads("""with big as (select * from l where l_qty > 10)
      |select * from big union all select * from big
      |order by l_key, l_part, l_qty, l_note""".stripMargin)
    assert(notes(kept).nonEmpty)
  }

  "A WITH table read twice" should "leave out the columns that no use reads" in {
    val kept = reads("""with big as (select * from l where l_qty > 10)
      |select a.l_key, count(*) as c from big a, big b where a.l_key = b.l_key
      |group by a.l_key order by a.l_key""".stripMargin)
    assert(notes(kept).isEmpty)
  }

  "A name in another case" should "still be read" in {
    val asked = reads("""select L_NOTE as n from l, p where l_part = p_key
      |and l_qty = (select min(l_qty) from l where l_part = p_key) order by n""".stripMargin)
    assert(notes(asked).contains("l_note"))
  }
