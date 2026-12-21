package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/** GROUP BY may name one select alias when that name is not a column of the frame. */
class TestSqlGroupAlias extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "a minute alias" should "match grouping by the extract" in {
    val aliased =
      """select extract(minute from EventTime) as m, count(*)
        |from hits group by m""".stripMargin
    val direct =
      """select extract(minute from EventTime), count(*)
        |from hits group by extract(minute from EventTime)""".stripMargin
    val tables = Map("hits" -> hits())
    val expected = List(
      Vector(Cell.Int32(0), Cell.Int64(1L)),
      Vector(Cell.Int32(1), Cell.Int64(2L)),
      Vector(Cell.Int32(2), Cell.Int64(1L)),
    )
    val found = same(aliased, tables)
    found shouldBe same(direct, tables)
    found shouldBe expected
  }

  "a minute alias" should "ignore case" in {
    val aliased =
      """select extract(minute from EventTime) as M, count(*)
        |from hits group by m""".stripMargin
    val direct =
      """select extract(minute from EventTime), count(*)
        |from hits group by extract(minute from EventTime)""".stripMargin
    same(aliased, Map("hits" -> hits())) shouldBe same(direct, Map("hits" -> hits()))
  }

  "a column alias" should "match grouping by that column" in {
    val aliased = "select UserID as u, count(*) from hits group by u"
    val direct = "select UserID, count(*) from hits group by UserID"
    val tables = Map("hits" -> hits())
    val expected = List(
      Vector(Cell.Int64(7L), Cell.Int64(2L)),
      Vector(Cell.Int64(8L), Cell.Int64(2L)),
    )
    val found = same(aliased, tables)
    found shouldBe same(direct, tables)
    found shouldBe expected
  }

  "an arithmetic alias" should "match grouping by the expression" in {
    val aliased = "select ResolutionWidth - 1 as w, count(*) from hits group by w"
    val direct =
      "select ResolutionWidth - 1, count(*) from hits group by ResolutionWidth - 1"
    val tables = Map("hits" -> hits())
    val expected = List(
      Vector(Cell.Int32(9), Cell.Int64(3L)),
      Vector(Cell.Int32(10), Cell.Int64(1L)),
    )
    val found = same(aliased, tables)
    found shouldBe same(direct, tables)
    found shouldBe expected
  }

  "a real column" should "win over a select alias of the same name" in {
    val shadowed = "select UserID as u, count(*) as UserID from hits group by UserID"
    val direct = "select UserID as u, count(*) from hits group by UserID"
    val tables = Map("hits" -> hits())
    same(shadowed, tables) shouldBe same(direct, tables)
  }

  "a real column" should "win when only the case differs" in {
    val shadowed = "select UserID, count(*) as userid from hits group by userid"
    val direct = "select UserID, count(*) from hits group by UserID"
    val tables = Map("hits" -> hits())
    same(shadowed, tables) shouldBe same(direct, tables)
  }

  "two select aliases" should "name the alias" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        "select UserID as u, count(*) as U from hits group by u",
        Map("hits" -> hits()),
      )
    }
    thrown.getMessage shouldBe "alias u names more than one select item"
  }

  "a missing name" should "keep the missing-column message" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        "select UserID, count(*) from hits group by missing",
        Map("hits" -> hits()),
      )
    }
    thrown.getMessage shouldBe "column missing is not in the table"
  }

  "an aggregate alias" should "be refused" in {
    refused("select count(*) as c from hits group by c", "Function", Map("hits" -> hits()))
  }

  "an ordinal" should "stay the select item" in {
    val tables = Map("hits" -> hits())
    val expected = List(Vector(Cell.Int32(1), Cell.Int64(4L)))
    same("select 1, count(*) as c from hits group by 1", tables) shouldBe expected
  }

  "HAVING a group key" should "compare the key in its own kind" in {
    val tables = Map("hits" -> hits())
    val kept = List(Vector(Cell.Int32(11), Cell.Int64(1L)))
    same(
      "select ResolutionWidth, count(*) as c from hits group by ResolutionWidth " +
        "having ResolutionWidth > 10 order by ResolutionWidth",
      tables,
    ) shouldBe kept
    same(
      "select ResolutionWidth as d, count(*) as c from hits group by ResolutionWidth " +
        "having d > 10 order by d",
      tables,
    ) shouldBe kept
    same(
      "select ResolutionWidth, count(*) as c from hits group by ResolutionWidth " +
        "having 10 < ResolutionWidth order by ResolutionWidth",
      tables,
    ) shouldBe kept
    same(
      "select ResolutionWidth, count(*) as c from hits group by ResolutionWidth " +
        "having ResolutionWidth > 10 and count(*) > 0 order by ResolutionWidth",
      tables,
    ) shouldBe kept
    same(
      "select UserID, count(*) as c from hits group by UserID having UserID > 7 order by UserID",
      tables,
    ) shouldBe List(Vector(Cell.Int64(8L), Cell.Int64(2L)))
    refused(
      "select ResolutionWidth, count(*) as c from hits group by ResolutionWidth " +
        "having missing > 10",
      "GreaterThan",
      tables,
    )
    refused(
      "select ResolutionWidth from hits where ResolutionWidth in ('abc')",
      "abc is not an int",
      tables,
    )
  }

  /** Both paths, ordered by the group key so partition order is not the assertion. */
  private def same(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
  ): List[Vector[Cell]] =
    val columnar = run(sql, tables, columnar = true)
    val plain = run(sql, tables, columnar = false)
    columnar shouldBe plain
    columnar

  private def run(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(result) =>
        val shape = PhysicalPlanner.lower(result.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        result.collect().toList.map(_.cells).sortBy(keyOf)
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")

  private def keyOf(cells: Vector[Cell]): Long = cells.lift(0) match
    case Some(Cell.Int32(value)) => value.toLong
    case Some(Cell.Int64(value)) => value
    case _ => fail("a group key is the first cell")

  private def hits(): DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.longs("EventTime", Array(0L, 60L, 61L, 120L)),
        WideInput.longs("UserID", Array(7L, 7L, 8L, 8L)),
        WideInput.ints("ResolutionWidth", Array(10, 11, 10, 10)),
      ),
      1,
    )
