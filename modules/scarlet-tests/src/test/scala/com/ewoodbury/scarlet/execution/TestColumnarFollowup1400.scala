package com.ewoodbury.scarlet.execution

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{BatchAccess, WideUtf8}
import com.ewoodbury.scarlet.javaapi.Table
import com.ewoodbury.scarlet.javaapi.sql.Sql as JavaSql
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Columnar results for outer-join absence marks and repeated output names. Wide SQL still refuses
 * right and full joins; a left join is the wide plan that publishes an absence mark today.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
class TestColumnarFollowup1400 extends AnyFunSuite with Matchers with SqlQueryCheck:

  test("a left join matches rows, DuckDB, and the Java cursor") {
    val sql = "select a.k, a.v, b.p from a left join b on a.k = b.k order by a.k, a.v, b.p"
    val _ = duckPaths(sql, ints)
    columnsMatch(sql, ints)
    javaCursor(sql) shouldBe Vector(
      (1, 10, Some(100)),
      (2, 20, None),
      (3, 30, Some(300)),
    )
  }

  test("a long left join keeps a missing partner null and a stored zero") {
    val left = Dataset.fromColumns(
      Vector(Column.int64("k", Array(1L, 2L)), Column.int64("v", Array(0L, 5L))),
    )
    val right = Dataset.fromColumns(
      Vector(Column.int64("k", Array(1L)), Column.int64("p", Array(0L))),
    )
    val joined = left.leftJoinColumns(right, 0, 0)
    lowered(joined) should include("LeftJoin")
    columnCells(joined) shouldBe rowCells(joined)
    val batch = onlyBatch(joined)
    val present = batch.presence(2)
    present.exists(bit => !bit) shouldBe true
    present.zip(batch.longs(2)).foreach { (bit, value) =>
      if !bit then value shouldBe 0L
    }
  }

  test("repeated output names keep both columns") {
    val left = Dataset.fromColumns(
      Vector(Column.int32("k", Array(1, 2, 3)), Column.int32("v", Array(10, 20, 30))),
    )
    val right = Dataset.fromColumns(
      Vector(Column.int32("k", Array(1, 3)), Column.int32("v", Array(7, 9))),
    )
    val joined = left.leftJoinColumns(right, 0, 0)
    lowered(joined) should include("LeftJoin")
    val batches = joined.collectColumns()
    batches.flatMap(_.fields.map(_.name)) shouldBe Vector("k", "v", "v")
    columnCells(joined) shouldBe rowCells(joined)
  }

  test("every kind, empty input, and nulls at word boundaries round-trip") {
    val rows = 66
    val present = Array.tabulate(rows)(row => row != 0 && row != 63 && row != 64 && row != 65)
    val ints = Array.tabulate(rows)(identity)
    val longs = Array.tabulate(rows)(_.toLong)
    val data = Dataset.fromColumns(
      Vector(
        Column.int32("id", ints),
        Column.nullableInt32("n", ints, present),
        Column.nullableInt64("l", longs, present),
        Column.nullableFloat64("d", longs.map(_.toDouble), present),
        Column.nullableFloat32("f", longs.map(_.toFloat), present),
        Column.nullableBool("b", Array.tabulate(rows)(row => row % 2 == 0), present),
        Column.nullableUtf8(
          "s",
          Array.tabulate(rows)(row => if row % 2 == 0 then "same" else "x"),
          present,
        ),
        Column.nullableDecimal("m", 8, 2, longs, present),
        Column.nullableDate("day", ints, present),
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
    val cursor = data.openColumns()
    try columnCellsOf(Vector(cursor.next())) shouldBe rowCells(data)
    finally cursor.close()
    val empty = Dataset.fromColumns(Vector(Column.int32("id", Array.empty[Int])))
    empty.collectColumns().map(_.rowCount).sum shouldBe 0
    val allNull = Dataset.fromColumns(
      Vector(Column.nullableInt32("n", Array(4, 5), Array(false, false))),
    )
    columnCells(allNull) shouldBe Vector(Vector(Cell.Null), Vector(Cell.Null))
    onlyBatch(allNull).presence(0).toSeq shouldBe Seq(false, false)
  }

  test("a shared dictionary string is one instance and a caller copy does not stick") {
    val column = DictUtf8Column.of(
      Array("same", "other"),
      Array(0, 0, 1),
      Validity.pack(3, row => row != 2),
      3,
    )
    val batch = new ColumnBatch(Vector(LogicalType.Utf8Dict), Vector(column), 3)
    val found = ColumnSliceInputs
      .inputs(Vector(batch), Vector(ColumnField("s", ColumnKind.Utf8)))
      .getOrElse(fail("text column declined"))
    val wide = found.headOption.getOrElse(fail("missing column")).toColumn
    wide match
      case text: WideUtf8 =>
        text.values(0) should be theSameInstanceAs text.values(1)
        text.cell(2) shouldBe Cell.Null
      case other => fail(s"unexpected $other")
    val dense = Dataset.fromColumns(Vector(Column.int32("id", Array(1, 2))))
    val out = onlyBatch(dense)
    val copy = out.ints(0)
    copy(0) = 9
    out.ints(0)(0) shouldBe 1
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
    val after = Dataset.fromColumns(Vector(Column.int32("id", Array(1))))
    after.collectColumns().map(_.rowCount).sum shouldBe 1
  }

  private val ints: Map[String, Dataset[Row]] =
    val left = Dataset.fromColumns(
      Vector(Column.int32("k", Array(1, 2, 3)), Column.int32("v", Array(10, 20, 30))),
    )
    val right = Dataset.fromColumns(
      Vector(Column.int32("k", Array(1, 3)), Column.int32("p", Array(100, 300))),
    )
    Map("a" -> left, "b" -> right)

  private def columnsMatch(sql: String, input: Map[String, Dataset[Row]]): Unit =
    Sql.run(sql, input) match
      case QueryResult.Rows(result) =>
        lowered(result) should include("Left")
        columnCells(result) shouldBe rowCells(result)
      case QueryResult.Value(_, _) => fail("expected rows")

  private def javaCursor(sql: String): Vector[(Int, Int, Option[Int])] =
    val tables = new java.util.HashMap[String, Table]()
    val _ = tables.put(
      "a",
      Table.builder().int32("k", Array(1, 2, 3)).int32("v", Array(10, 20, 30)).build(),
    )
    val _ =
      tables.put("b", Table.builder().int32("k", Array(1, 3)).int32("p", Array(100, 300)).build())
    val cursor = JavaSql.run(sql, tables).openCursor()
    try
      var rows = Vector.empty[(Int, Int, Option[Int])]
      while cursor.hasNext() do
        val batch = cursor.next()
        val keys = batch.column(0).intValues()
        val values = batch.column(1).intValues()
        val payload = batch.column(2).intValues()
        val present = batch.column(2).present()
        var row = 0
        while row < batch.rowCount() do
          val right = if present(row) then Some(payload(row)) else None
          rows = rows :+ (keys(row), values(row), right)
          row += 1
      rows
    finally cursor.close()

  private def lowered(data: Dataset[Row]): String =
    PhysicalPlanner.lower(data.plan).map(_.shape).getOrElse("none")

  private def columnCells(data: Dataset[Row]): Vector[Vector[Cell]] =
    columnCellsOf(data.collectColumns())

  private def columnCellsOf(batches: Vector[ColumnarBatch]): Vector[Vector[Cell]] =
    batches.flatMap { batch =>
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
