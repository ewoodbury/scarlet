package com.ewoodbury.scarlet.columnar

import java.util.concurrent.atomic.AtomicLong

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Fused selection-vector filtering across dictionary strings, float32, temporal, decimal, binary,
 * uuid, and null predicates, checked against a row-at-a-time reference.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.SeqApply", "org.wartremover.warts.IterableOps"),
)
class TestSelectionVectorFusion extends AnyFlatSpec with Matchers:

  private val rows = 5003
  private val columns = 10

  private def table: WideColumns =
    val statuses = Array.tabulate(rows) { row =>
      row % 5 match
        case 0 => "active"
        case 1 => "pending"
        case 2 => "inactive"
        case 3 => ""
        case _ => "active"
    }
    val statusPresent = Array.tabulate(rows)(row => row % 7 != 0)
    val floats = Array.tabulate(rows) { row =>
      if row % 17 == 0 then Float.NaN else (row % 19 - 9).toFloat / 2.0f
    }
    val floatPresent = Array.tabulate(rows)(row => row % 11 != 0)
    val days = Array.tabulate(rows)(row => row % 1000 - 500)
    val dayPresent = Array.tabulate(rows)(row => row % 13 != 0)
    val moments = Array.tabulate(rows)(row => row.toLong * 1000L - 2_000_000L)
    val momentPresent = Array.tabulate(rows)(row => row % 19 != 0)
    val clocks = Array.tabulate(rows)(row => (row.toLong * 137L) % 86_400_000_000L)
    val clockPresent = Array.tabulate(rows)(row => row % 23 != 0)
    val amounts = Array.tabulate(rows)(row => (row - 2500).toLong)
    val amountPresent = Array.tabulate(rows)(row => row % 29 != 0)
    val raws = Array.tabulate(rows) { row =>
      if row % 3 == 0 then BinaryBytes(Array[Byte](1, 2))
      else if row % 3 == 1 then BinaryBytes(Array[Byte](1, 2, 3))
      else BinaryBytes.empty
    }
    val rawPresent = Array.tabulate(rows)(row => row % 31 != 0)
    val msbs = Array.tabulate(rows)(row => (row % 7).toLong)
    val lssbs = Array.tabulate(rows)(row => (row % 11).toLong)
    val uuidPresent = Array.tabulate(rows)(row => row % 37 != 0)
    val ints = Array.tabulate(rows)(row => row - 1000)
    val intPresent = Array.tabulate(rows)(row => row % 41 != 0)
    val longs = Array.tabulate(rows)(row => row.toLong * 3L - 7L)
    val longPresent = Array.tabulate(rows)(row => row % 43 != 0)
    WideColumns(
      Vector(
        WideInput.nullableStrings("status", statuses, statusPresent),
        WideInput.nullableFloats("f", floats, floatPresent),
        WideInput.nullableDates("day", days, dayPresent),
        WideInput.nullableTimestamps("moment", moments, momentPresent),
        WideInput.nullableTimes("clock", clocks, clockPresent),
        WideInput.nullableDecimals("amount", 10, 2, amounts, amountPresent),
        WideInput.nullableBinaries("raw", raws, rawPresent),
        WideInput.nullableUuids("id", msbs, lssbs, uuidPresent),
        WideInput.nullableInts("n", ints, intPresent),
        WideInput.nullableLongs("k", longs, longPresent),
      ),
    )

  private def mixedFilters: Vector[(Int, ColumnCompare)] = Vector(
    0 -> ColumnCompare(CompareOp.Eq, ColumnLiteral.Utf8s(Vector("active", "pending"))),
    1 -> ColumnCompare(CompareOp.Ge, ColumnLiteral.Float32(0.0f)),
    2 -> ColumnCompare(CompareOp.Ge, ColumnLiteral.Date(-200)),
    3 -> ColumnCompare(CompareOp.Lt, ColumnLiteral.Timestamp(10_000_000L)),
    4 -> ColumnCompare(CompareOp.Le, ColumnLiteral.Time(80_000_000_000L)),
    5 -> ColumnCompare(CompareOp.Gt, ColumnLiteral.Decimal(10, 1, 10L)),
    6 -> ColumnCompare(CompareOp.Ne, ColumnLiteral.Binary(BinaryBytes(Array[Byte](1, 2)))),
    7 -> ColumnCompare(CompareOp.Eq, ColumnLiteral.Uuid(3L, 4L)),
    8 -> ColumnCompare(CompareOp.Ge, ColumnLiteral.Int32(0)),
  )

  private def filterSteps(filters: Vector[(Int, ColumnCompare)]): Vector[Step] =
    filters.map((ordinal, compare) => Step.Filter(ordinal, compare))

  private def reference(
      source: WideColumns,
      filters: Vector[(Int, ColumnCompare)],
      spec: Option[Vector[(Int, String)]] = None,
      from: Int = 0,
      until: Int = rows,
  ): Vector[Vector[Cell]] =
    source.rows
      .slice(from, until)
      .filter { row =>
        filters.forall { (ordinal, compare) =>
          val kind = source.fields.lift(ordinal).map(_.kind).getOrElse(ColumnKind.Int32)
          val cell = row.cells.lift(ordinal).getOrElse(Cell.Null)
          if compare.keepsAbsent(kind) then cell == Cell.Null
          else cell != Cell.Null && compare.keep(cell)
        }
      }
      .map { row =>
        spec match
          case Some(names) =>
            names.map((ordinal, _) => row.cells.lift(ordinal).getOrElse(Cell.Null))
          case None => row.cells
      }

  private def sameCell(left: Cell, right: Cell): Boolean = (left, right) match
    case (Cell.Float32(a), Cell.Float32(b)) =>
      java.lang.Float.floatToRawIntBits(a) == java.lang.Float.floatToRawIntBits(b)
    case (Cell.Float64(a), Cell.Float64(b)) =>
      java.lang.Double.doubleToRawLongBits(a) == java.lang.Double.doubleToRawLongBits(b)
    case _ => left == right

  private def assertRows(got: Vector[Vector[Cell]], expected: Vector[Vector[Cell]]): Unit =
    if got.size != expected.size then fail(s"row count ${got.size} != ${expected.size}")
    val mismatch = got.zip(expected).zipWithIndex.find { (pair, _) =>
      pair._1.size != pair._2.size || !pair._1.zip(pair._2).forall(sameCell)
    }
    mismatch match
      case Some(((actual, wanted), index)) =>
        fail(s"row $index: got $actual expected $wanted")
      case None => ()

  private def run(
      source: WideColumns,
      steps: Vector[Step],
      from: Int = 0,
      until: Int = rows,
  ): (Vector[ColumnField], ColumnBatch) =
    NarrowPipeline.run(source.fields, WideBatch.encode(source), steps, from, until)

  "mixed-kind selection-vector fusion" should "fuse filters and a project into one pass" in {
    val source = table
    val batch = WideBatch.encode(source)
    val spec = Vector((0, "status"), (8, "n"), (5, "amount"), (7, "id"))
    val steps = filterSteps(mixedFilters) :+ Step.Project(spec)
    NarrowPipeline.fusesAll(source.fields, batch, steps) shouldBe true
    val sink = new CountingSink
    val (fields, out) = ColumnMetrics.withSink(sink) {
      NarrowPipeline.run(source.fields, batch, steps)
    }
    sink.batchCount shouldBe 1L
    fields shouldBe Vector(
      ColumnField("status", ColumnKind.Utf8),
      ColumnField("n", ColumnKind.Int32),
      ColumnField("amount", ColumnKind.Decimal(10, 2)),
      ColumnField("id", ColumnKind.Uuid),
    )
    val expected = reference(source, mixedFilters, Some(spec))
    expected.nonEmpty shouldBe true
    WideBatch.decode(out, fields).map(_.cells) shouldBe expected
  }

  it should "fuse a range split whose union matches the whole pass" in {
    val source = table
    val steps = filterSteps(mixedFilters)
    val whole = WideBatch.decode(run(source, steps)._2, source.fields).map(_.cells)
    val first = WideBatch.decode(run(source, steps, 0, 2000)._2, source.fields).map(_.cells)
    val second = WideBatch.decode(run(source, steps, 2000, rows)._2, source.fields).map(_.cells)
    (first ++ second) shouldBe whole
    whole shouldBe reference(source, mixedFilters)
  }

  "dictionary string filters" should "compare codes for eq, ne, lists, absence, and nulls" in {
    val source = table
    val cases = Vector(
      Vector(0 -> ColumnCompare(CompareOp.Eq, ColumnLiteral.Utf8("active"))),
      Vector(0 -> ColumnCompare(CompareOp.Ne, ColumnLiteral.Utf8("active"))),
      Vector(0 -> ColumnCompare(CompareOp.Eq, ColumnLiteral.Utf8("missing"))),
      Vector(0 -> ColumnCompare(CompareOp.Ne, ColumnLiteral.Utf8("missing"))),
      Vector(0 -> ColumnCompare(CompareOp.Eq, ColumnLiteral.Utf8s(Vector("pending", "")))),
      Vector(0 -> ColumnCompare(CompareOp.Ne, ColumnLiteral.Bool(false))),
      Vector(
        0 -> ColumnCompare(CompareOp.Eq, ColumnLiteral.Utf8("active")),
        8 -> ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(0)),
      ),
    )
    cases.foreach { filters =>
      val steps = filterSteps(filters)
      NarrowPipeline.fusesAll(source.fields, WideBatch.encode(source), steps) shouldBe true
      val got = WideBatch.decode(run(source, steps)._2, source.fields).map(_.cells)
      withClue(s"$filters: ") {
        assertRows(got, reference(source, filters))
      }
    }
  }

  it should "resolve the dictionary per batch, including different code orders" in {
    val first = WideColumns(
      Vector(WideInput.strings("s", Array("a", "b", "a", "c"))),
    )
    val second = WideColumns(
      Vector(WideInput.strings("s", Array("b", "a", "b", "a"))),
    )
    val compare = ColumnCompare(CompareOp.Eq, ColumnLiteral.Utf8("a"))
    def selected(table: WideColumns): Vector[Cell] =
      val (fields, batch) = NarrowPipeline.run(
        table.fields,
        WideBatch.encode(table),
        Vector(Step.Filter(0, compare)),
      )
      WideBatch.decode(batch, fields).map(_.cells.headOption.getOrElse(Cell.Null))
    selected(first) shouldBe Vector(Cell.Utf8("a"), Cell.Utf8("a"))
    selected(second) shouldBe Vector(Cell.Utf8("a"), Cell.Utf8("a"))
  }

  "scalar kind filters" should "preserve float32 NaN, temporal, decimal, binary, and uuid semantics" in {
    val source = table
    val cases = Vector(
      Vector(1 -> ColumnCompare(CompareOp.Gt, ColumnLiteral.Float32(0.0f))),
      Vector(1 -> ColumnCompare(CompareOp.Ne, ColumnLiteral.Float32(1.5f))),
      Vector(1 -> ColumnCompare(CompareOp.Eq, ColumnLiteral.Float32s(Vector(1.5f, Float.NaN)))),
      Vector(2 -> ColumnCompare(CompareOp.Lt, ColumnLiteral.Date(0))),
      Vector(2 -> ColumnCompare(CompareOp.Eq, ColumnLiteral.Dates(Vector(-1, 0, 1)))),
      Vector(3 -> ColumnCompare(CompareOp.Ge, ColumnLiteral.Timestamp(0L))),
      Vector(3 -> ColumnCompare(CompareOp.Eq, ColumnLiteral.Timestamps(Vector(0L, 1000L)))),
      Vector(4 -> ColumnCompare(CompareOp.Lt, ColumnLiteral.Time(1_000_000_000L))),
      Vector(4 -> ColumnCompare(CompareOp.Eq, ColumnLiteral.Times(Vector(0L, 137L)))),
      Vector(5 -> ColumnCompare(CompareOp.Eq, ColumnLiteral.Decimal(10, 1, 10L))),
      Vector(5 -> ColumnCompare(CompareOp.Gt, ColumnLiteral.Decimal(10, 0, 0L))),
      Vector(5 -> ColumnCompare(CompareOp.Eq, ColumnLiteral.Decimals(10, 1, Vector(10L, 100L)))),
      Vector(
        6 -> ColumnCompare(CompareOp.Eq, ColumnLiteral.Binary(BinaryBytes(Array[Byte](1, 2)))),
      ),
      Vector(
        6 -> ColumnCompare(CompareOp.Ne, ColumnLiteral.Binary(BinaryBytes(Array[Byte](1, 2)))),
      ),
      Vector(
        6 -> ColumnCompare(
          CompareOp.Eq,
          ColumnLiteral.Binaries(Vector(BinaryBytes(Array[Byte](1, 2)), BinaryBytes.empty)),
        ),
      ),
      Vector(7 -> ColumnCompare(CompareOp.Eq, ColumnLiteral.Uuid(3L, 4L))),
      Vector(7 -> ColumnCompare(CompareOp.Ne, ColumnLiteral.Uuid(3L, 4L))),
      Vector(
        7 -> ColumnCompare(CompareOp.Eq, ColumnLiteral.Uuids(Vector(3L, 4L), Vector(4L, 5L))),
      ),
      Vector(6 -> ColumnCompare(CompareOp.Ne, ColumnLiteral.Bool(false))),
    )
    cases.foreach { filters =>
      val steps = filterSteps(filters)
      NarrowPipeline.fusesAll(source.fields, WideBatch.encode(source), steps) shouldBe true
      val got = WideBatch.decode(run(source, steps)._2, source.fields).map(_.cells)
      withClue(s"$filters: ") {
        assertRows(got, reference(source, filters))
      }
    }
  }

  it should "put NaN above every number and drop null rows on float32 comparisons and lists" in {
    val source = WideColumns(
      Vector(
        WideInput.nullableFloats(
          "f",
          Array(1.5f, Float.NaN, 0.0f, -0.0f, 2.0f),
          Array(true, true, true, true, false),
        ),
      ),
    )
    def select(compare: ColumnCompare): Vector[Cell] =
      val (fields, batch) =
        NarrowPipeline.run(
          source.fields,
          WideBatch.encode(source),
          Vector(Step.Filter(0, compare)),
        )
      WideBatch.decode(batch, fields).map(_.cells.headOption.getOrElse(Cell.Null))
    // As text, because a NaN is not equal to itself in Scala.
    def texts(compare: ColumnCompare): Vector[String] = select(compare).collect {
      case Cell.Float32(value) => String.valueOf(value)
    }
    texts(ColumnCompare(CompareOp.Gt, ColumnLiteral.Float32(0.0f))) shouldBe Vector("1.5", "NaN")
    texts(ColumnCompare(CompareOp.Ne, ColumnLiteral.Float32(1.5f))) shouldBe
      Vector("NaN", "0.0", "-0.0")
    texts(ColumnCompare(CompareOp.Eq, ColumnLiteral.Float32s(Vector(1.5f, Float.NaN)))) shouldBe
      Vector("1.5", "NaN")
  }

  "IsNull and IsNotNull" should "fuse as boolean computes and filters" in {
    val source = table
    val nullSteps = Vector(
      Step.Compute(ColumnExpr.IsNull(0), "isnull"),
      Step.Filter(columns, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true))),
    )
    NarrowPipeline.fusesAll(source.fields, WideBatch.encode(source), nullSteps) shouldBe true
    val (nullFields, nullBatch) = run(source, nullSteps)
    nullFields.last shouldBe ColumnField("isnull", ColumnKind.Bool)
    val nullRows = WideBatch.decode(nullBatch, nullFields).map(_.cells)
    nullRows.map(_.last) shouldBe Vector.fill(nullRows.size)(Cell.Bool(true))
    val expectedNull = source.rows.filter(row => row.cells.lift(0).contains(Cell.Null))
    assertRows(nullRows.map(_.dropRight(1)), expectedNull.map(_.cells))

    val notNullSteps = Vector(
      Step.Compute(ColumnExpr.IsNull(0), "isnull"),
      Step.Compute(ColumnExpr.Not(columns), "isnotnull"),
      Step.Filter(columns + 1, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true))),
    )
    NarrowPipeline.fusesAll(source.fields, WideBatch.encode(source), notNullSteps) shouldBe true
    val (notNullFields, notNullBatch) = run(source, notNullSteps)
    val notNullRows = WideBatch.decode(notNullBatch, notNullFields).map(_.cells)
    notNullRows.map(_.last) shouldBe Vector.fill(notNullRows.size)(Cell.Bool(true))
    val expectedNotNull = source.rows.filter(row => !row.cells.lift(0).contains(Cell.Null))
    assertRows(notNullRows.map(_.dropRight(2)), expectedNotNull.map(_.cells))
  }

  it should "compute IsNull on a null-free column as false" in {
    val source = WideColumns(Vector(WideInput.ints("n", Array(1, 2, 3))))
    val steps = Vector(
      Step.Compute(ColumnExpr.IsNull(0), "isnull"),
      Step.Compute(ColumnExpr.IsTrue(1), "istrue"),
    )
    val (fields, batch) = NarrowPipeline.run(source.fields, WideBatch.encode(source), steps)
    WideBatch.decode(batch, fields).map(_.cells) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Bool(false), Cell.Bool(false)),
      Vector(Cell.Int32(2), Cell.Bool(false), Cell.Bool(false)),
      Vector(Cell.Int32(3), Cell.Bool(false), Cell.Bool(false)),
    )
  }

  "fused counts, sums, and folds" should "agree with the surviving rows" in {
    val source = table
    val batch = WideBatch.encode(source)
    val steps = filterSteps(
      Vector(
        0 -> ColumnCompare(CompareOp.Eq, ColumnLiteral.Utf8s(Vector("active", "pending"))),
        1 -> ColumnCompare(CompareOp.Ge, ColumnLiteral.Float32(0.0f)),
        5 -> ColumnCompare(CompareOp.Gt, ColumnLiteral.Decimal(10, 0, 0L)),
        6 -> ColumnCompare(CompareOp.Ne, ColumnLiteral.Binary(BinaryBytes(Array[Byte](1, 2)))),
      ),
    )
    NarrowPipeline.fusesAll(source.fields, batch, steps) shouldBe true
    val survivors = source.rows.filter { row =>
      val status = row.cells.lift(0).getOrElse(Cell.Null)
      val f = row.cells.lift(1).getOrElse(Cell.Null)
      val amount = row.cells.lift(5).getOrElse(Cell.Null)
      val raw = row.cells.lift(6).getOrElse(Cell.Null)
      val statusOk = status == Cell.Utf8("active") || status == Cell.Utf8("pending")
      val fOk = f match
        case Cell.Float32(value) => java.lang.Float.isNaN(value) || value >= 0.0f
        case _ => false
      val amountOk = amount match
        case Cell.Decimal(_, _, value) => value > 0L
        case _ => false
      val rawOk = raw match
        case Cell.Binary(value) => value != BinaryBytes(Array[Byte](1, 2))
        case _ => false
      statusOk && fOk && amountOk && rawOk
    }
    survivors.nonEmpty shouldBe true
    NarrowPipeline.count(source.fields, batch, steps, 0, rows) shouldBe Some(
      survivors.size.toLong,
    )
    val expectedSum = survivors.flatMap(_.cells.lift(9)).collect { case Cell.Int64(v) => v }.sum
    NarrowPipeline.sum(source.fields, batch, steps, 9, 0, rows) shouldBe Some(expectedSum)
    val keySum = new AtomicLong(0L)
    val valueSum = new AtomicLong(0L)
    val count = new AtomicLong(0L)
    val sink = new NarrowPipeline.RowSink:
      def add(key: Long, keyPresent: Boolean, value: Long, valuePresent: Boolean): Unit =
        val _ = count.incrementAndGet()
        if keyPresent then
          val _ = keySum.addAndGet(key)
        if valuePresent then
          val _ = valueSum.addAndGet(value)
      def keyColumn(column: Column, from: Int, until: Int): Unit =
        val _ = (column, from, until)
    NarrowPipeline.fold(source.fields, batch, steps, 8, 9, 0, rows, sink) shouldBe true
    count.get() shouldBe survivors.size.toLong
    val expectedKey =
      survivors.flatMap(_.cells.lift(8)).collect { case Cell.Int32(v) => v.toLong }.sum
    keySum.get() shouldBe expectedKey
    valueSum.get() shouldBe expectedSum
  }

  "empty batches" should "fuse and return empty columns" in {
    val source = WideColumns(
      Vector(
        WideInput.strings("status", Array.empty[String]),
        WideInput.floats("f", Array.empty[Float]),
        WideInput.dates("day", Array.empty[Int]),
        WideInput.timestamps("moment", Array.empty[Long]),
        WideInput.times("clock", Array.empty[Long]),
        WideInput.decimals("amount", 10, 2, Array.empty[Long]),
        WideInput.binaries("raw", Array.empty[BinaryBytes]),
        WideInput.uuids("id", Array.empty[Long], Array.empty[Long]),
        WideInput.ints("n", Array.empty[Int]),
      ),
    )
    val steps = filterSteps(mixedFilters.take(8)) :+ Step.Project(Vector((0, "status"), (8, "n")))
    val batch = WideBatch.encode(source)
    NarrowPipeline.fusesAll(source.fields, batch, steps) shouldBe true
    val (fields, out) = NarrowPipeline.run(source.fields, batch, steps)
    out.length shouldBe 0
    fields shouldBe Vector(
      ColumnField("status", ColumnKind.Utf8),
      ColumnField("n", ColumnKind.Int32),
    )
    NarrowPipeline.count(source.fields, batch, steps, 0, 0) shouldBe Some(0L)
  }
