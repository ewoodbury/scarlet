package externaluser

import java.util.concurrent.CancellationException

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * Public columnar results and owned ingest from outside `com.ewoodbury.scarlet`: owned `WideInput`
 * builders build a table, `collectColumns` and `openColumns` return columnar batches that match
 * `collect` row for row (including nulls and row-fallback output), the cursor closes early and at
 * the end, and copying builders isolate caller arrays.
 */
class TestExternalUserColumnarBatch extends AnyFunSuite with Matchers:

  private def table: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ownedInts("id", Array(1, 2, 3, 4)),
        WideInput.ownedNullableLongs(
          "amount",
          Array(10L, 0L, 30L, 40L),
          Array(true, false, true, true),
        ),
        WideInput.ownedDoubles("score", Array(1.5, 2.5, 3.5, 4.5)),
        WideInput.ownedFloats("ratio", Array(0.5f, 1.5f, 2.5f, 3.5f)),
        WideInput.ownedBools("active", Array(true, false, true, false)),
        WideInput.ownedNullableStrings(
          "name",
          Array("ada", "", "cy", "dee"),
          Array(true, false, true, true),
        ),
        WideInput.ownedNullableDecimals(
          "price",
          6,
          2,
          Array(125L, 0L, 250L, 400L),
          Array(true, false, true, true),
        ),
      ),
      2,
    )

  test("owned builders feed collectColumns and match collect row for row") {
    val rows = table
    val expected = rows.collect().toVector
    val batches = rows.collectColumns()
    batches.length shouldBe 2
    batches.map(_.length).sum shouldBe 4
    batches.map(_.fields).distinct should have size 1
    rowsOf(batches) shouldBe expected
    val first = batches.headOption.getOrElse(fail("expected a batch"))
    first.fields.map(_.name) shouldBe
      Vector("id", "amount", "score", "ratio", "active", "name", "price")
    first.ints(0).toVector shouldBe Vector(1, 2)
    first.longs(1).toVector shouldBe Vector(10L, 0L)
    first.presence(1).toVector shouldBe Vector(true, false)
    first.doubles(2).toVector shouldBe Vector(1.5, 2.5)
    first.floats(3).toVector shouldBe Vector(0.5f, 1.5f)
    first.bools(4).toVector shouldBe Vector(true, false)
    first.strings(5).toVector shouldBe Vector("ada", "")
    first.presence(5).toVector shouldBe Vector(true, false)
    first.longs(6).toVector shouldBe Vector(125L, 0L)
    first.fields.lift(6).map(_.kind) shouldBe Some(ColumnKind.Decimal(6, 2))
    first.rowCount shouldBe first.length
    first.columnCount shouldBe 7
    an[IllegalArgumentException] should be thrownBy first.doubles(0)
    val direct = WideColumns(Vector(WideInput.ownedInts("x", Array(7, 8)))).columnar
    direct.ints(0).toVector shouldBe Vector(7, 8)
  }

  test("a time column exposes times through columnar batches") {
    val rows = DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3)),
        WideInput.nullableTimes(
          "t",
          Array(0L, 3_723_500_000L, 0L),
          Array(true, true, false),
        ),
      ),
      1,
    )
    val batches = rows.collectColumns()
    rowsOf(batches) shouldBe rows.collect().toVector
    val first = batches.headOption.getOrElse(fail("expected a batch"))
    first.fields.map(_.kind) shouldBe Vector(ColumnKind.Int32, ColumnKind.Time)
    first.times(1).toVector shouldBe Vector(0L, 3_723_500_000L, 0L)
    first.presence(1).toVector shouldBe Vector(true, true, false)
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
    val filtered = table
      .filterColumn(0, ColumnCompare(CompareOp.Ge, ColumnLiteral.Int32(2)))
      .projectColumns(Vector(0 -> "id", 2 -> "score"))
    rowsOf(filtered.collectColumns()) shouldBe filtered.collect().toVector
    rowsOf(filtered.openColumns().toVector) shouldBe filtered.collect().toVector
    val sqlRows = Sql.run(
      "select id, count(*) as n from sales where id >= 2 group by id",
      Map("sales" -> table),
    ) match
      case SqlResult.Rows(rows) => rows
      case other => fail(s"expected rows, got $other")
    rowsOf(sqlRows.collectColumns()) shouldBe sqlRows.collect().toVector
    rowsOf(sqlRows.openColumns().toVector) shouldBe sqlRows.collect().toVector
  }

  test("row-fallback partitions become columnar batches") {
    val rows = table.mapPartitions(iterator => iterator)
    val expected = rows.collect().toVector
    rowsOf(rows.collectColumns()) shouldBe expected
    rowsOf(rows.openColumns().toVector) shouldBe expected
  }

  test("collectColumns honors QueryOptions and overrides retained SQL options") {
    val token = CancellationToken()
    token.cancel()
    an[CancellationException] should be thrownBy
      table.collectColumns(QueryOptions(cancellation = Some(token)))
    table.collectColumns(QueryOptions()).length shouldBe 2
    val sqlRows = Sql.run(
      "select id from sales",
      Map("sales" -> table),
      QueryOptions(cancellation = Some(token)),
    ) match
      case SqlResult.Rows(rows) => rows
      case other => fail(s"expected rows, got $other")
    an[CancellationException] should be thrownBy sqlRows.collectColumns()
    sqlRows.collectColumns(QueryOptions()).map(_.length).sum shouldBe 4
  }

  test("openColumns honors QueryOptions cancellation") {
    val token = CancellationToken()
    token.cancel()
    an[CancellationException] should be thrownBy
      table.openColumns(QueryOptions(cancellation = Some(token)))
    table.openColumns(QueryOptions()).toVector.length shouldBe 2
  }

  test("copying builders isolate caller arrays and owned builders validate") {
    val ids = Array(1, 2, 3)
    val copied = WideInput.ints("id", ids)
    ids(0) = 99
    val rows = DistCollection.ofColumns(Vector(copied), 1).collect().map(_.cells).toVector
    rows shouldBe Vector(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
    val dense = DistCollection
      .ofColumns(
        Vector(
          WideInput.ownedLongs("l", Array(1L, 2L)),
          WideInput.ownedDoubles("d", Array(1.0, 2.0)),
          WideInput.ownedFloats("f", Array(1.0f, 2.0f)),
          WideInput.ownedBools("b", Array(true, false)),
          WideInput.ownedStrings("s", Array("x", "y")),
          WideInput.ownedDecimals("m", 4, 2, Array(123L, 456L)),
          WideInput.ownedInts("i", Array(1, 2), Array(true, false)),
        ),
        1,
      )
      .collect()
      .toVector
    dense.length shouldBe 2
    an[IllegalArgumentException] should be thrownBy WideInput.ownedInts("", Array(1))
    an[IllegalArgumentException] should be thrownBy
      WideInput.ownedNullableInts("id", Array(1, 2), Array(true))
    an[IllegalArgumentException] should be thrownBy
      WideInput.ownedNullableStrings("name", Array("a"), Array(true, false))
    an[IllegalArgumentException] should be thrownBy
      WideInput.ownedNullableDecimals("m", 2, 0, Array(100L), Array(true))
    an[IllegalArgumentException] should be thrownBy
      WideInput.ownedNullableDecimals("m", 2, 3, Array(1L), Array(true))
  }

  private def rowsOf(batches: Vector[ColumnarBatch]): Vector[WideRow] =
    batches.flatMap { batch =>
      val columns: Array[Array[Cell]] = batch.fields.zipWithIndex.map { (field, ordinal) =>
        val present = batch.presence(ordinal)
        field.kind match
          case ColumnKind.Int32 =>
            val values = batch.ints(ordinal)
            Array.tabulate[Cell](batch.length) { row =>
              if present(row) then Cell.Int32(values(row)) else Cell.Null
            }
          case ColumnKind.Int64 =>
            val values = batch.longs(ordinal)
            Array.tabulate[Cell](batch.length) { row =>
              if present(row) then Cell.Int64(values(row)) else Cell.Null
            }
          case ColumnKind.Float64 =>
            val values = batch.doubles(ordinal)
            Array.tabulate[Cell](batch.length) { row =>
              if present(row) then Cell.Float64(values(row)) else Cell.Null
            }
          case ColumnKind.Float32 =>
            val values = batch.floats(ordinal)
            Array.tabulate[Cell](batch.length) { row =>
              if present(row) then Cell.Float32(values(row)) else Cell.Null
            }
          case ColumnKind.Bool =>
            val values = batch.bools(ordinal)
            Array.tabulate[Cell](batch.length) { row =>
              if present(row) then Cell.Bool(values(row)) else Cell.Null
            }
          case ColumnKind.Utf8 =>
            val values = batch.strings(ordinal)
            Array.tabulate[Cell](batch.length) { row =>
              if present(row) then Cell.Utf8(values(row)) else Cell.Null
            }
          case ColumnKind.Decimal(precision, scale) =>
            val values = batch.longs(ordinal)
            Array.tabulate[Cell](batch.length) { row =>
              if present(row) then Cell.Decimal(precision, scale, values(row)) else Cell.Null
            }
          case ColumnKind.Date =>
            val values = batch.dates(ordinal)
            Array.tabulate[Cell](batch.length) { row =>
              if present(row) then Cell.Date(values(row)) else Cell.Null
            }
          case ColumnKind.Timestamp =>
            val values = batch.timestamps(ordinal)
            Array.tabulate[Cell](batch.length) { row =>
              if present(row) then Cell.Timestamp(values(row)) else Cell.Null
            }
          case ColumnKind.Time =>
            val values = batch.times(ordinal)
            Array.tabulate[Cell](batch.length) { row =>
              if present(row) then Cell.Time(values(row)) else Cell.Null
            }
          case ColumnKind.Binary =>
            val values = batch.binaries(ordinal)
            Array.tabulate[Cell](batch.length) { row =>
              if present(row) then Cell.Binary(values(row)) else Cell.Null
            }
          case ColumnKind.Uuid =>
            val msbs = batch.uuidMsbs(ordinal)
            val lssbs = batch.uuidLssbs(ordinal)
            Array.tabulate[Cell](batch.length) { row =>
              if present(row) then Cell.Uuid(msbs(row), lssbs(row)) else Cell.Null
            }
      }.toArray
      Vector.tabulate(batch.length) { row =>
        WideRow(batch.fields, columns.iterator.map(column => column(row)).toVector)
      }
    }
