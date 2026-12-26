package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Scan alignment through a `TableSource` batch over every kind, with nulls on the middle row. */
class TestScanAlignUnboxed extends AnyFlatSpec with Matchers:

  ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("i32", ColumnKind.Int32),
    ColumnField("i64", ColumnKind.Int64),
    ColumnField("f64", ColumnKind.Float64),
    ColumnField("f32", ColumnKind.Float32),
    ColumnField("b", ColumnKind.Bool),
    ColumnField("s", ColumnKind.Utf8),
    ColumnField("dec", ColumnKind.Decimal(10, 2)),
    ColumnField("d", ColumnKind.Date),
    ColumnField("ts", ColumnKind.Timestamp),
    ColumnField("tm", ColumnKind.Time),
    ColumnField("bin", ColumnKind.Binary),
    ColumnField("u", ColumnKind.Uuid),
  )

  private val present = Array(true, false, true)

  private def column(name: String): Column = name match
    case "i32" => Column.nullableInt32(name, Array(1, 0, 3), present)
    case "i64" => Column.nullableInt64(name, Array(10L, 0L, 30L), present)
    case "f64" => Column.nullableFloat64(name, Array(1.5, 0.0, -0.0), present)
    case "f32" => Column.nullableFloat32(name, Array(1.5f, 0.0f, -0.0f), present)
    case "b" => Column.nullableBool(name, Array(true, false, false), present)
    case "s" => Column.nullableUtf8(name, Array("a", "", "c"), present)
    case "dec" => Column.nullableDecimal(name, 10, 2, Array(100L, 0L, 300L), present)
    case "d" => Column.nullableDate(name, Array(1, 0, 3), present)
    case "ts" => Column.nullableTimestamp(name, Array(10L, 0L, 30L), present)
    case "tm" => Column.nullableTime(name, Array(10L, 0L, 30L), present)
    case "bin" =>
      Column.nullableBinary(
        name,
        Array(BinaryBytes(Array[Byte](1)), BinaryBytes.empty, BinaryBytes(Array[Byte](3))),
        present,
      )
    case "u" => Column.nullableUuid(name, Array(1L, 0L, 3L), Array(10L, 0L, 30L), present)
    case other => throw new IllegalArgumentException(s"column $other is not in the table")

  private val source: TableSource = new TableSource:
    val schema: Vector[ColumnField] = TestScanAlignUnboxed.this.schema

    def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
      val names = projection.map(_.toVector).getOrElse(schema.map(_.name))
      ColumnarCursor.of(Vector(Column.batch(names.map(column))))

  private def run(sql: String): Vector[Vector[Cell]] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(source))) match
      case QueryResult.Rows(rows) => rows.collect().toVector.map(_.cells)
      case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")

      case QueryResult.Value(None, _) => fail("expected a scalar value")
  private val row0 = Vector(
    Cell.Int32(1),
    Cell.Int64(10L),
    Cell.Float64(1.5),
    Cell.Float32(1.5f),
    Cell.Bool(true),
    Cell.Utf8("a"),
    Cell.Decimal(10, 2, 100L),
    Cell.Date(1),
    Cell.Timestamp(10L),
    Cell.Time(10L),
    Cell.Binary(BinaryBytes(Array[Byte](1))),
    Cell.Uuid(1L, 10L),
  )
  private val row2 = Vector(
    Cell.Int32(3),
    Cell.Int64(30L),
    Cell.Float64(-0.0),
    Cell.Float32(-0.0f),
    Cell.Bool(false),
    Cell.Utf8("c"),
    Cell.Decimal(10, 2, 300L),
    Cell.Date(3),
    Cell.Timestamp(30L),
    Cell.Time(30L),
    Cell.Binary(BinaryBytes(Array[Byte](3))),
    Cell.Uuid(3L, 30L),
  )

  "scan alignment" should "return every kind with the middle row null" in {
    run("select * from t") shouldBe Vector(row0, Vector.fill(12)(Cell.Null), row2)
  }

  it should "reorder and drop columns" in {
    run("select s, i32 from t") shouldBe Vector(
      Vector(Cell.Utf8("a"), Cell.Int32(1)),
      Vector(Cell.Null, Cell.Null),
      Vector(Cell.Utf8("c"), Cell.Int32(3)),
    )
  }

  it should "honor LIMIT and filters" in {
    run("select i32 from t limit 1") shouldBe Vector(Vector(Cell.Int32(1)))
    run("select i32 from t where i32 > 1") shouldBe Vector(Vector(Cell.Int32(3)))
  }
