package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicReference

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, ExecutionService}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Single-column distinct reads only the columns the query names. `COUNT(DISTINCT)` skips nulls.
 * `SELECT DISTINCT` keeps one null. A float keeps one canonical NaN. `-0.0` and `0.0` are one
 * value, and the first zero's bits are kept. The distinct count uses the same canonical bits.
 */
class TestScanDistinct extends AnyFlatSpec with Matchers with SqlBatch:

  private val schema = Vector(
    ColumnField("a", ColumnKind.Int32),
    ColumnField("b", ColumnKind.Utf8),
    ColumnField("c", ColumnKind.Int32),
    ColumnField("d", ColumnKind.Int64),
    ColumnField("e", ColumnKind.Date),
    ColumnField("f", ColumnKind.Timestamp),
    ColumnField("g", ColumnKind.Float64),
  )

  "a projected count distinct" should "read one column and skip nulls" in {
    val seen = projections()
    val tables = Map("t" -> Dataset.fromSource(source(seen)))
    scalar("select count(distinct a) from t", tables) shouldBe 2L
    seen.get() shouldBe Vector(Some(Seq("a")))
    EngineConfig.set(base.copy(columnarExecution = false))
    val plain = projections()
    scalar(
      "select count(distinct a) from t",
      Map("t" -> Dataset.fromSource(source(plain))),
    ) shouldBe 2L
    plain.get() shouldBe Vector(Some(Seq("a")))
  }

  it should "count strings, longs, dates, and timestamps across batches" in {
    val tables = Map("t" -> Dataset.fromSource(source(projections())))
    scalar("select count(distinct b) from t", tables) shouldBe 3L
    scalar("select count(distinct d) from t", tables) shouldBe 3L
    scalar("select count(distinct e) from t", tables) shouldBe 2L
    scalar("select count(distinct f) from t", tables) shouldBe 2L
  }

  it should "keep the filter column and the counted column" in {
    val seen = projections()
    scalar(
      "select count(distinct a) from t where c > 25",
      Map("t" -> Dataset.fromSource(source(seen))),
    ) shouldBe 1L
    seen.get() shouldBe Vector(Some(Seq("a", "c")))
  }

  it should "count zero rows as zero" in {
    val seen = projections()
    scalar(
      "select count(distinct a) from t",
      Map("t" -> Dataset.fromSource(empty(seen))),
    ) shouldBe 0L
    // The only column is the whole schema, so the scan is asked for every column.
    seen.get() shouldBe Vector[Option[Seq[String]]](None)
  }

  it should "return no rows from an empty table" in {
    val seen = projections()
    // The only column is the whole schema, so the scan is asked for every column.
    cells("select distinct a from t", Map("t" -> Dataset.fromSource(empty(seen)))) shouldBe Vector
      .empty[Cell]
    seen.get() shouldBe Vector[Option[Seq[String]]](None)
  }

  "a projected select distinct" should "read the projected column and keep one null" in {
    val seen = projections()
    val tables = Map("t" -> Dataset.fromSource(source(seen)))
    cells("select distinct a from t", tables) shouldBe Vector(
      Cell.Int32(1),
      Cell.Null,
      Cell.Int32(2),
    )
    seen.get() shouldBe Vector(Some(Seq("a")))
  }

  it should "keep an empty string and collapse a repeat" in {
    val seen = projections()
    cells(
      "select distinct b from t",
      Map("t" -> Dataset.fromSource(source(seen))),
    ) shouldBe Vector(
      Cell.Utf8("x"),
      Cell.Utf8("y"),
      Cell.Utf8(""),
    )
    seen.get() shouldBe Vector(Some(Seq("b")))
  }

  it should "keep one NaN and the first signed zero" in {
    val seen = projections()
    val tables = Map("t" -> Dataset.fromSource(source(seen)))
    marks(cells("select distinct g from t", tables)) shouldBe Vector(
      bits(0.0),
      bits(Double.NaN),
      bits(1.0),
      "null",
    )
    seen.get() shouldBe Vector(Some(Seq("g")))
    // This count skips null and uses the same canonical bits: 0.0, NaN, and 1.0.
    val scanned = Dataset.fromSource(source(projections()))
    ExecutionService.get.countWideDistinct(scanned.plan, 6) shouldBe 3L
  }

  "a distinct of two columns" should "still read both when the parent keeps one" in {
    val seen = projections()
    val tables = Map("t" -> Dataset.fromSource(pair(seen)))
    cells("select a from (select distinct a, b from t) s", tables)
      .map(markInt)
      .sorted shouldBe Vector("1", "1", "2", "null")
    // Both columns of this table, so the scan is asked for the whole schema.
    seen.get() shouldBe Vector(None)
  }

  private def projections(): AtomicReference[Vector[Option[Seq[String]]]] =
    new AtomicReference[Vector[Option[Seq[String]]]](Vector.empty)

  private def scalar(sql: String, tables: Map[String, Dataset[Row]]): Long =
    Sql.run(sql, tables) match
      case QueryResult.Value(Some(value), _) => value
      case QueryResult.Value(None, _) => fail("expected a scalar")
      case QueryResult.Rows(_) => fail("expected a scalar")

  private def cells(sql: String, tables: Map[String, Dataset[Row]]): Vector[Cell] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) =>
        rows.collect().toVector.map { row =>
          row.cells.lift(0).getOrElse(fail("empty row"))
        }
      case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")

      case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def marks(found: Vector[Cell]): Vector[String] =
    found.map {
      case Cell.Null => "null"
      case Cell.Float64(value) => bits(value)
      case other => fail(s"unexpected $other")
    }

  private def bits(value: Double): String =
    java.lang.Double.doubleToLongBits(value).toString

  private def markInt(cell: Cell): String = cell match
    case Cell.Null => "null"
    case Cell.Int32(value) => value.toString
    case other => fail(s"unexpected $other")

  private def source(seen: AtomicReference[Vector[Option[Seq[String]]]]): TableSource =
    new TableSource:
      val schema: Vector[ColumnField] = TestScanDistinct.this.schema

      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val _ = seen.updateAndGet(found => found :+ projection)
        val _ = limit
        val names = projection.map(_.toVector).getOrElse(schema.map(_.name))
        ColumnarCursor.of(
          Vector(batch(names, 0, 3), batch(names, 3, 6)),
        )

      private def batch(names: Vector[String], from: Int, until: Int): ColumnarBatch =
        Column.batch(names.map(name => column(name, from, until)))

  private def empty(seen: AtomicReference[Vector[Option[Seq[String]]]]): TableSource =
    new TableSource:
      val schema: Vector[ColumnField] = Vector(ColumnField("a", ColumnKind.Int32))

      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val _ = seen.updateAndGet(found => found :+ projection)
        val _ = limit
        val _ = projection
        ColumnarCursor.of(Vector.empty[ColumnarBatch])

  private def pair(seen: AtomicReference[Vector[Option[Seq[String]]]]): TableSource =
    new TableSource:
      val schema: Vector[ColumnField] = Vector(
        ColumnField("a", ColumnKind.Int32),
        ColumnField("b", ColumnKind.Int32),
      )

      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val _ = seen.updateAndGet(found => found :+ projection)
        val _ = limit
        val names = projection.map(_.toVector).getOrElse(schema.map(_.name))
        val rows = Vector((1, 10), (1, 20), (0, 30), (2, 40))
        val present = Array(true, true, false, true)
        val columns = names.map {
          case "a" =>
            Column.nullableInt32("a", rows.map(_._1).toArray, present)
          case "b" => Column.int32("b", rows.map(_._2).toArray)
          case other => fail(s"column $other is not in the table")
        }
        ColumnarCursor.of(Vector(Column.batch(columns)))

  private val intsA = Array(1, 1, 0, 2, 2, 0)
  private val intsAPresent = Array(true, true, false, true, true, false)
  private val textsB = Array("x", "x", "y", "", "", "y")
  private val intsC = Array(10, 20, 30, 40, 40, 10)
  private val longsD = Array(5L, 5L, 6L, 6L, 7L, 7L)
  private val datesE = Array(0, 0, 1, 1, 0, 0)
  private val datesEPresent = Array(true, true, true, true, false, false)
  private val stampsF = Array(10L, 10L, 11L, 11L, 0L, 0L)
  private val stampsFPresent = Array(true, true, true, true, false, false)
  private val doublesG = Array(0.0, -0.0, Double.NaN, Double.NaN, 1.0, 0.0)
  private val doublesGPresent = Array(true, true, true, true, true, false)

  private def column(name: String, from: Int, until: Int): Column = name match
    case "a" =>
      Column.nullableInt32("a", copyInt(intsA, from, until), copyBool(intsAPresent, from, until))
    case "b" => Column.utf8("b", copyText(textsB, from, until))
    case "c" => Column.int32("c", copyInt(intsC, from, until))
    case "d" => Column.int64("d", copyLong(longsD, from, until))
    case "e" =>
      Column.nullableDate("e", copyInt(datesE, from, until), copyBool(datesEPresent, from, until))
    case "f" =>
      Column.nullableTimestamp(
        "f",
        copyLong(stampsF, from, until),
        copyBool(stampsFPresent, from, until),
      )
    case "g" =>
      Column.nullableFloat64(
        "g",
        copyDouble(doublesG, from, until),
        copyBool(doublesGPresent, from, until),
      )
    case other => fail(s"column $other is not in the table")

  private def copyInt(values: Array[Int], from: Int, until: Int): Array[Int] =
    java.util.Arrays.copyOfRange(values, from, until)

  private def copyLong(values: Array[Long], from: Int, until: Int): Array[Long] =
    java.util.Arrays.copyOfRange(values, from, until)

  private def copyDouble(values: Array[Double], from: Int, until: Int): Array[Double] =
    java.util.Arrays.copyOfRange(values, from, until)

  private def copyBool(values: Array[Boolean], from: Int, until: Int): Array[Boolean] =
    java.util.Arrays.copyOfRange(values, from, until)

  private def copyText(values: Array[String], from: Int, until: Int): Array[String] =
    java.util.Arrays.copyOfRange(values, from, until)
