package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** GROUP BY may name one select alias when that name is not a column of the frame. */
class TestSqlGroupAlias extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "HAVING a group key" should "filter the keys-first frame" in {
    val tables = Map("dept" -> departments)
    val kept = List(
      Vector(Cell.Int32(2), Cell.Int64(2L)),
      Vector(Cell.Int32(3), Cell.Int64(3L)),
    )
    samePaths(
      "select dept, count(*) as c from dept group by dept having dept > 1 order by dept",
      tables,
    )._1 shouldBe kept
    samePaths(
      "select dept as d, count(*) as c from dept group by dept having d > 1 order by d",
      tables,
    )._1 shouldBe kept
    samePaths(
      "select dept, count(*) as c from dept group by dept having 1 < dept order by dept",
      tables,
    )._1 shouldBe kept
    samePaths(
      "select dept, count(*) as c from dept group by dept having dept > 1 and count(*) > 0 order by dept",
      tables,
    )._1 shouldBe kept
    samePaths(
      "select dept, site, count(*) as c from dept group by site, dept having dept > 1 order by dept, site",
      tables,
    )._1 shouldBe List(
      Vector(Cell.Int32(2), Cell.Int32(1), Cell.Int64(1L)),
      Vector(Cell.Int32(2), Cell.Int32(2), Cell.Int64(1L)),
      Vector(Cell.Int32(3), Cell.Int32(1), Cell.Int64(1L)),
      Vector(Cell.Int32(3), Cell.Int32(2), Cell.Int64(2L)),
    )
  }

  it should "filter long, string, and decimal keys" in {
    samePaths(
      "select UserID, count(*) as c from hits group by UserID having UserID > 7 order by UserID",
      Map("hits" -> hits()),
    )._1 shouldBe List(Vector(Cell.Int64(8L), Cell.Int64(2L)))
    samePaths(
      "select label, count(*) as c from dept group by label having label > 'b' order by label",
      Map("dept" -> departments),
    )._1 shouldBe List(Vector(Cell.Utf8("c"), Cell.Int64(3L)))
    samePaths(
      "select rate, count(*) as c from dept group by rate having rate > 2.50 order by rate",
      Map("dept" -> departments),
    )._1 shouldBe List(Vector(Cell.Decimal(4, 2, 300L), Cell.Int64(3L)))
  }

  it should "combine a key with a nullable aggregate in OR" in {
    val tables = Map("dept" -> departments)
    samePaths(
      "select dept, max(v) as m, count(*) as c from dept group by dept having dept = 1 or max(v) > 0 order by dept",
      tables,
    )._1 shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(1L)),
      Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int64(2L)),
    )
    samePaths(
      "select dept, max(v) as m, count(*) as c from dept group by dept having dept = 3 or max(v) > 0 order by dept",
      tables,
    )._1 shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(1L)),
      Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int64(2L)),
      Vector(Cell.Int32(3), Cell.Null, Cell.Int64(3L)),
    )
  }

  it should "keep the refusal for a name that is not a key or aggregate" in {
    refused(
      "select dept, count(*) as c from dept group by dept having missing > 1",
      "that SQL syntax",
      Map("dept" -> departments),
    )
  }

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
    refused("select count(*) as c from hits group by c", "that function", Map("hits" -> hits()))
  }

  "an ordinal" should "stay the select item" in {
    val tables = Map("hits" -> hits())
    val expected = List(Vector(Cell.Int32(1), Cell.Int64(4L)))
    same("select 1, count(*) as c from hits group by 1", tables) shouldBe expected
  }

  /** Both paths, ordered by the group key so partition order is not the assertion. */
  private def same(
      sql: String,
      tables: Map[String, Dataset[Row]],
  ): List[Vector[Cell]] =
    val columnar = run(sql, tables, columnar = true)
    val plain = run(sql, tables, columnar = false)
    columnar shouldBe plain
    columnar

  private def run(
      sql: String,
      tables: Map[String, Dataset[Row]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case QueryResult.Rows(result) =>
        val shape = PhysicalPlanner.lower(result.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        result.collect().toList.map(_.cells).sortBy(keyOf)
      case QueryResult.Value(Some(_), _) => fail(s"expected rows: $sql")

      case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def keyOf(cells: Vector[Cell]): Long = cells.lift(0) match
    case Some(Cell.Int32(value)) => value.toLong
    case Some(Cell.Int64(value)) => value
    case _ => fail("a group key is the first cell")

  private val departments: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("dept", Array(1, 2, 2, 3, 3, 3)),
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
        WideInput.ints("site", Array(1, 1, 2, 1, 2, 2)),
        WideInput.nullableInts(
          "v",
          Array(10, 0, 20, 0, 0, 0),
          Array(true, false, true, false, false, false),
        ),
        WideInput.strings("label", Array("a", "b", "b", "c", "c", "c")),
        WideInput.decimals("rate", 4, 2, Array(100L, 200L, 200L, 300L, 300L, 300L)),
      ),
      1,
    )

  private def hits(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.longs("EventTime", Array(0L, 60L, 61L, 120L)),
        WideInput.longs("UserID", Array(7L, 7L, 8L, 8L)),
        WideInput.ints("ResolutionWidth", Array(10, 11, 10, 10)),
      ),
      1,
    )
