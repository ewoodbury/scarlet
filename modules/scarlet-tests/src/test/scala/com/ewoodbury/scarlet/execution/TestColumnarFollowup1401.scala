package com.ewoodbury.scarlet.execution

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.BatchAccess
import com.ewoodbury.scarlet.javaapi.Table
import com.ewoodbury.scarlet.javaapi.sql.Sql as JavaSql
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Dictionary text stays coded on the columnar result path until a reader asks for strings. Wide
 * SQL still refuses right and full joins, so a left join is the outer plan that publishes an
 * absence mark.
 */
class TestColumnarFollowup1401 extends AnyFunSuite with Matchers with SqlQueryCheck:

  test("dictionary text matches rows, DuckDB, and the Java cursor") {
    val sql = "select s, id from t order by id"
    val _ = duckPaths(sql, textTable)
    columnsMatch(sql, textTable)
    val tables = new java.util.HashMap[String, Table]()
    val _ = tables.put(
      "t",
      Table.builder().utf8("s", Array("aa", "aa", "b")).int32("id", Array(1, 2, 3)).build(),
    )
    val cursor = JavaSql.run(sql, tables).openCursor()
    try
      cursor.hasNext() shouldBe true
      val batch = cursor.next()
      val text = batch.column(0).stringValues()
      text.toVector shouldBe Vector("aa", "aa", "b")
      text(0) should be theSameInstanceAs text(1)
      batch.column(1).intValues().toVector shouldBe Vector(1, 2, 3)
      val row = batch.row(0)
      row.values()(0) shouldBe "aa"
      row.isNull(0) shouldBe false
    finally cursor.close()
  }

  test("a shared dictionary string is one instance and a caller copy does not stick") {
    val data = Dataset.fromColumns(
      Vector(
        Column.utf8("s", Array("same", "same", "other")),
        Column.int32("id", Array(1, 2, 3)),
      ),
    )
    val batch = onlyBatch(data)
    val first = batch.strings(0)
    val second = batch.strings(0)
    first should not be theSameInstanceAs(second)
    first(0) should be theSameInstanceAs first(1)
    first(0) should be theSameInstanceAs second(0)
    first(0) = "changed"
    batch.strings(0)(0) shouldBe "same"
    batch.ints(1)(0) shouldBe 1
    val ints = batch.ints(1)
    ints(0) = 9
    batch.ints(1)(0) shouldBe 1
  }

  test("nulls, an empty batch, and word boundaries round-trip") {
    val rows = 66
    val present = Array.tabulate(rows)(row => row != 0 && row != 63 && row != 64 && row != 65)
    val text = Array.tabulate(rows)(row => if row % 2 == 0 then "same" else "x")
    val data = Dataset.fromColumns(
      Vector(
        Column.nullableUtf8("s", text, present),
        Column.int32("id", Array.tabulate(rows)(identity)),
      ),
    )
    columnCells(data) shouldBe rowCells(data)
    val batch = onlyBatch(data)
    val flags = batch.presence(0)
    flags.toVector shouldBe present.toVector
    val strings = batch.strings(0)
    strings.length shouldBe rows
    present.indices.foreach { row =>
      if present(row) then strings(row) shouldBe text(row)
      else strings(row) shouldBe ""
    }
    val empty = Dataset.fromColumns(Vector(Column.utf8("s", Array.empty[String])))
    empty.collectColumns().map(_.rowCount).sum shouldBe 0
    val allNull = Dataset.fromColumns(
      Vector(Column.nullableUtf8("s", Array("kept", "kept"), Array(false, false))),
    )
    columnCells(allNull) shouldBe Vector(Vector(Cell.Null), Vector(Cell.Null))
    val nulls = onlyBatch(allNull)
    nulls.presence(0).toVector shouldBe Vector(false, false)
    nulls.strings(0).toVector shouldBe Vector("", "")
    val dense = Dataset.fromColumns(Vector(Column.utf8("s", Array("a", "b"))))
    onlyBatch(dense).presence(0).toVector shouldBe Vector(true, true)
  }

  test("every kind still matches the row path when text is beside it") {
    val rows = 4
    val present = Array(true, false, true, true)
    val longs = Array(1L, 2L, 3L, 4L)
    val data = Dataset.fromColumns(
      Vector(
        Column.int32("id", Array(1, 2, 3, 4)),
        Column.nullableInt32("n", Array(1, 2, 3, 4), present),
        Column.nullableInt64("l", longs, present),
        Column.nullableFloat64("d", longs.map(_.toDouble), present),
        Column.nullableFloat32("f", longs.map(_.toFloat), present),
        Column.nullableBool("b", Array(true, false, true, false), present),
        Column.nullableUtf8("s", Array("same", "same", "other", "same"), present),
        Column.nullableDecimal("m", 8, 2, longs, present),
        Column.nullableDate("day", Array(1, 2, 3, 4), present),
        Column.nullableTimestamp("ts", longs, present),
        Column.nullableTime("clock", longs, present),
        Column.nullableBinary(
          "blob",
          Array.tabulate(rows)(row => BinaryBytes(Array(row.toByte))),
          present,
        ),
        Column.nullableUuid("u", longs, longs.map(value => value + 1L), present),
      ),
    )
    columnCells(data) shouldBe rowCells(data)
  }

  test("a left join and repeated names keep text and a missing partner") {
    val sql = "select a.k, a.s, b.s from a left join b on a.k = b.k order by a.k"
    val _ = duckPaths(sql, joinTables)
    columnsMatch(sql, joinTables)
    val left = Dataset.fromColumns(
      Vector(
        Column.int32("k", Array(1, 2, 3)),
        Column.utf8("s", Array("a", "a", "b")),
      ),
    )
    val right = Dataset.fromColumns(
      Vector(
        Column.int32("k", Array(1, 3)),
        Column.utf8("s", Array("a", "c")),
      ),
    )
    val joined = left.leftJoinColumns(right, 0, 0)
    lowered(joined) should include("LeftJoin")
    joined.collectColumns().flatMap(_.fields.map(_.name)) shouldBe Vector("k", "s", "s")
    columnCells(joined) shouldBe rowCells(joined)
    val batch = onlyBatch(joined)
    batch.presence(2).exists(bit => !bit) shouldBe true
    batch.strings(1)(0) shouldBe "a"
  }

  test("maxResultRows and a memory limit still fail, and the account is released") {
    val left = Dataset.fromColumns(
      Vector(
        Column.int32("k", Array.tabulate(80)(identity)),
        Column.utf8("s", Array.fill(80)("abcdefghij")),
      ),
    )
    val right =
      Dataset.fromColumns(Vector(Column.int32("k", Array(0)), Column.int32("p", Array(1))))
    val joined = left.leftJoinColumns(right, 0, 0)
    an[RowLimitExceededException] should be thrownBy
      joined.collectColumns(QueryOptions(maxResultRows = Some(2)))
    an[MemoryLimitExceededException] should be thrownBy
      joined.collectColumns(QueryOptions(memoryLimitBytes = Some(1000L)))
    val after = Dataset.fromColumns(Vector(Column.utf8("s", Array("ok"))))
    after.collectColumns().flatMap(batch => batch.strings(0).toVector) shouldBe Vector("ok")
  }

  private val textTable: Map[String, Dataset[Row]] =
    Map(
      "t" -> Dataset.fromColumns(
        Vector(
          Column.utf8("s", Array("aa", "aa", "b")),
          Column.int32("id", Array(1, 2, 3)),
        ),
      ),
    )

  private val joinTables: Map[String, Dataset[Row]] =
    Map(
      "a" -> Dataset.fromColumns(
        Vector(
          Column.int32("k", Array(1, 2, 3)),
          Column.utf8("s", Array("a", "a", "b")),
        ),
      ),
      "b" -> Dataset.fromColumns(
        Vector(
          Column.int32("k", Array(1, 3)),
          Column.utf8("s", Array("a", "c")),
        ),
      ),
    )

  private def columnsMatch(sql: String, input: Map[String, Dataset[Row]]): Unit =
    Sql.run(sql, input) match
      case QueryResult.Rows(result) =>
        columnCells(result) shouldBe rowCells(result)
      case QueryResult.Value(_, _) => fail("expected rows")

  private def columnCells(data: Dataset[Row]): Vector[Vector[Cell]] =
    data.collectColumns().flatMap { batch =>
      val width = batch.columnCount
      (0 until batch.rowCount).toVector.map { row =>
        (0 until width).toVector.map(ordinal => BatchAccess.column(batch, ordinal).cell(row))
      }
    }

  private def rowCells(data: Dataset[Row]): Vector[Vector[Cell]] =
    data.collect().toVector.map(_.cells)

  private def onlyBatch(data: Dataset[Row]): ColumnarBatch =
    val batches = data.collectColumns()
    batches.size shouldBe 1
    batches.headOption.getOrElse(fail("missing batch"))

  private def lowered(data: Dataset[Row]): String =
    PhysicalPlanner.lower(data.plan).map(_.shape).getOrElse("none")
