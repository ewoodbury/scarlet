package externaluser

import java.util.concurrent.CancellationException

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Public columnar results from outside `com.ewoodbury.scarlet`: copying [[Column]] factories build
 * a table, `collectColumns` and `openColumns` match `collect` row for row, a SQL `SELECT` projects
 * one column, the cursor closes early and at the end, and copying builders isolate caller arrays.
 * Owned-builder checks live in `com.ewoodbury.scarlet.core.TestOwnedColumnBuilders`.
 */
class TestExternalUserColumnarBatch extends AnyFunSuite with Matchers:

  private def table: Dataset[Row] =
    Dataset.fromColumns(
      Vector(
        Column.int32("id", Array(1, 2, 3, 4)),
        Column.nullableInt64(
          "amount",
          Array(10L, 0L, 30L, 40L),
          Array(true, false, true, true),
        ),
        Column.float64("score", Array(1.5, 2.5, 3.5, 4.5)),
        Column.float32("ratio", Array(0.5f, 1.5f, 2.5f, 3.5f)),
        Column.bool("active", Array(true, false, true, false)),
        Column.nullableUtf8(
          "name",
          Array("ada", "", "cy", "dee"),
          Array(true, false, true, true),
        ),
        Column.nullableDecimal(
          "price",
          6,
          2,
          Array(125L, 0L, 250L, 400L),
          Array(true, false, true, true),
        ),
      ),
    )

  test("copying builders feed collectColumns and match collect row for row") {
    val rows = table
    val expected = rows.collect().toVector
    val batches = rows.collectColumns()
    batches.length shouldBe 1
    batches.map(_.rowCount).sum shouldBe 4
    batches.map(_.fields).distinct should have size 1
    rowsOf(batches) shouldBe expected
    val first = batches.headOption.getOrElse(fail("expected a batch"))
    first.fields.map(_.name) shouldBe
      Vector("id", "amount", "score", "ratio", "active", "name", "price")
    first.ints(0).toVector shouldBe Vector(1, 2, 3, 4)
    first.longs(1).toVector shouldBe Vector(10L, 0L, 30L, 40L)
    first.presence(1).toVector shouldBe Vector(true, false, true, true)
    first.doubles(2).toVector shouldBe Vector(1.5, 2.5, 3.5, 4.5)
    first.floats(3).toVector shouldBe Vector(0.5f, 1.5f, 2.5f, 3.5f)
    first.bools(4).toVector shouldBe Vector(true, false, true, false)
    first.strings(5).toVector shouldBe Vector("ada", "", "cy", "dee")
    first.presence(5).toVector shouldBe Vector(true, false, true, true)
    first.longs(6).toVector shouldBe Vector(125L, 0L, 250L, 400L)
    first.fields.lift(6).map(_.kind) shouldBe Some(ColumnKind.Decimal(6, 2))
    first.rowCount shouldBe 4
    first.columnCount shouldBe 7
    an[IllegalArgumentException] should be thrownBy first.doubles(0)
  }

  test("a time column exposes times through columnar batches") {
    val rows = Dataset.fromColumns(
      Vector(
        Column.int32("id", Array(1, 2, 3)),
        Column.nullableTime(
          "t",
          Array(0L, 3_723_500_000L, 0L),
          Array(true, true, false),
        ),
      ),
    )
    val batches = rows.collectColumns()
    rowsOf(batches) shouldBe rows.collect().toVector
    val first = batches.headOption.getOrElse(fail("expected a batch"))
    first.fields.map(_.kind) shouldBe Vector(ColumnKind.Int32, ColumnKind.Time)
    first.times(1).toVector shouldBe Vector(0L, 3_723_500_000L, 0L)
    first.presence(1).toVector shouldBe Vector(true, true, false)
  }

  test("batch array accessors return copies") {
    val batch = table.collectColumns().headOption.getOrElse(fail("expected a batch"))
    val ints = batch.ints(0)
    ints(0) = 99
    batch.ints(0)(0) shouldBe 1
    val present = batch.presence(1)
    present(0) = false
    batch.presence(1)(0) shouldBe true
    val strings = batch.strings(5)
    strings(0) = "changed"
    batch.strings(5)(0) shouldBe "ada"
  }

  test("SQL select projects one column and collectColumns names that column") {
    val projected = Sql.run("select amount from sales", Map("sales" -> table)) match
      case QueryResult.Rows(rows) => rows
      case other => fail(s"expected rows, got $other")
    projected.collect().map(_.cells).toVector shouldBe Vector(
      Vector(Cell.Int64(10L)),
      Vector(Cell.Null),
      Vector(Cell.Int64(30L)),
      Vector(Cell.Int64(40L)),
    )
    val batches = projected.collectColumns()
    batches.flatMap(_.fields.map(_.name)).distinct shouldBe Vector("amount")
    rowsOf(batches) shouldBe projected.collect().toVector
  }

  test("openColumns yields the same batches and closes on close and at the end") {
    val expected = rowsOf(table.collectColumns())
    val cursor = table.openColumns()
    val batches = cursor.toVector
    rowsOf(batches) shouldBe expected
    cursor.hasNext shouldBe false
    cursor.close()
    cursor.close()
    an[NoSuchElementException] should be thrownBy cursor.next()
    val early = table.openColumns()
    early.hasNext shouldBe true
    early.close()
    early.hasNext shouldBe false
    an[NoSuchElementException] should be thrownBy early.next()
  }

  test("wide and SQL row results expose columnar batches") {
    val filtered = table.filter { row =>
      row.cells.headOption match
        case Some(Cell.Int32(id)) => id >= 2
        case _ => false
    }
    rowsOf(filtered.collectColumns()) shouldBe filtered.collect().toVector
    rowsOf(filtered.openColumns().toVector) shouldBe filtered.collect().toVector
    val sqlRows = Sql.run(
      "select id, count(*) as n from sales where id >= 2 group by id",
      Map("sales" -> table),
    ) match
      case QueryResult.Rows(rows) => rows
      case other => fail(s"expected rows, got $other")
    rowsOf(sqlRows.collectColumns()) shouldBe sqlRows.collect().toVector
    rowsOf(sqlRows.openColumns().toVector) shouldBe sqlRows.collect().toVector
  }

  test("row-fallback partitions become columnar batches") {
    val rows = table.filter((_: Row) => true)
    val expected = rows.collect().toVector
    rowsOf(rows.collectColumns()) shouldBe expected
    rowsOf(rows.openColumns().toVector) shouldBe expected
  }

  test("collectColumns honors QueryOptions and overrides retained SQL options") {
    val token = CancellationToken()
    token.cancel()
    an[CancellationException] should be thrownBy
      table.collectColumns(QueryOptions(cancellation = Some(token)))
    table.collectColumns(QueryOptions()).length shouldBe 1
    val sqlRows = Sql.run(
      "select id from sales",
      Map("sales" -> table),
      Seq.empty,
      QueryOptions(cancellation = Some(token)),
    ) match
      case QueryResult.Rows(rows) => rows
      case other => fail(s"expected rows, got $other")
    an[CancellationException] should be thrownBy sqlRows.collectColumns()
    sqlRows.collectColumns(QueryOptions()).map(_.rowCount).sum shouldBe 4
  }

  test("openColumns honors QueryOptions cancellation") {
    val token = CancellationToken()
    token.cancel()
    an[CancellationException] should be thrownBy
      table.openColumns(QueryOptions(cancellation = Some(token)))
    table.openColumns(QueryOptions()).toVector.length shouldBe 1
  }

  test("copying builders isolate caller arrays") {
    val ids = Array(1, 2, 3)
    val copied = Column.int32("id", ids)
    ids(0) = 99
    val rows = Dataset.fromColumns(Vector(copied)).collect().map(_.cells).toVector
    rows shouldBe Vector(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
  }

  private def rowsOf(batches: Vector[ColumnarBatch]): Vector[Row] =
    batches.flatMap { batch =>
      val columns: Array[Array[Cell]] = batch.fields.zipWithIndex.map { (field, ordinal) =>
        val present = batch.presence(ordinal)
        field.kind match
          case ColumnKind.Unsupported(reason) => throw new IllegalArgumentException(reason)
          case ColumnKind.Struct(_) | ColumnKind.List(_) | ColumnKind.Map(_, _) =>
            throw new IllegalArgumentException(s"${field.kind} is not supported")
          case ColumnKind.Int32 =>
            val values = batch.ints(ordinal)
            Array.tabulate[Cell](batch.rowCount) { row =>
              if present(row) then Cell.Int32(values(row)) else Cell.Null
            }
          case ColumnKind.Int64 =>
            val values = batch.longs(ordinal)
            Array.tabulate[Cell](batch.rowCount) { row =>
              if present(row) then Cell.Int64(values(row)) else Cell.Null
            }
          case ColumnKind.Float64 =>
            val values = batch.doubles(ordinal)
            Array.tabulate[Cell](batch.rowCount) { row =>
              if present(row) then Cell.Float64(values(row)) else Cell.Null
            }
          case ColumnKind.Float32 =>
            val values = batch.floats(ordinal)
            Array.tabulate[Cell](batch.rowCount) { row =>
              if present(row) then Cell.Float32(values(row)) else Cell.Null
            }
          case ColumnKind.Bool =>
            val values = batch.bools(ordinal)
            Array.tabulate[Cell](batch.rowCount) { row =>
              if present(row) then Cell.Bool(values(row)) else Cell.Null
            }
          case ColumnKind.Utf8 =>
            val values = batch.strings(ordinal)
            Array.tabulate[Cell](batch.rowCount) { row =>
              if present(row) then Cell.Utf8(values(row)) else Cell.Null
            }
          case ColumnKind.Decimal(precision, scale) =>
            val values = batch.longs(ordinal)
            Array.tabulate[Cell](batch.rowCount) { row =>
              if present(row) then Cell.Decimal(precision, scale, values(row)) else Cell.Null
            }
          case ColumnKind.Date =>
            val values = batch.dates(ordinal)
            Array.tabulate[Cell](batch.rowCount) { row =>
              if present(row) then Cell.Date(values(row)) else Cell.Null
            }
          case ColumnKind.Timestamp =>
            val values = batch.timestamps(ordinal)
            Array.tabulate[Cell](batch.rowCount) { row =>
              if present(row) then Cell.Timestamp(values(row)) else Cell.Null
            }
          case ColumnKind.Time =>
            val values = batch.times(ordinal)
            Array.tabulate[Cell](batch.rowCount) { row =>
              if present(row) then Cell.Time(values(row)) else Cell.Null
            }
          case ColumnKind.Binary =>
            val values = batch.binaries(ordinal)
            Array.tabulate[Cell](batch.rowCount) { row =>
              if present(row) then Cell.Binary(values(row)) else Cell.Null
            }
          case ColumnKind.Uuid =>
            val msbs = batch.uuidMsbs(ordinal)
            val lssbs = batch.uuidLsbs(ordinal)
            Array.tabulate[Cell](batch.rowCount) { row =>
              if present(row) then Cell.Uuid(msbs(row), lssbs(row)) else Cell.Null
            }
      }.toArray
      Vector.tabulate(batch.rowCount) { row =>
        Row(batch.fields, columns.iterator.map(column => column(row)).toVector)
      }
    }
