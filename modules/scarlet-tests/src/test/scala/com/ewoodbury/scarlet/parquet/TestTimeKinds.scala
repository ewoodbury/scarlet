package com.ewoodbury.scarlet.parquet

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}
import java.nio.charset.StandardCharsets
import java.nio.file.Files

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.io.{CsvReader, CsvWriter, NdjsonReader, NdjsonWriter}
import com.ewoodbury.scarlet.parquet.internal.{LeafSchema, ParquetFormat}
import com.ewoodbury.scarlet.support.Check

/**
 * TIME is microseconds since midnight, 00:00:00 through 23:59:59.999999, stored as `Int64`. It
 * round-trips through collect and the columnar batches, compares, sorts, groups, joins, and takes
 * min, max, and count distinct on the long paths. Sum and average refuse by name; out-of-range
 * values are refused at build and parse time. CSV, NDJSON and Parquet use `HH:MM:SS[.ffffff]`;
 * Parquet stores micros since midnight.
 */
class TestTimeKinds extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  "a time column" should "round-trip microseconds and a null slot of zero" in {
    val present = Array(true, false, true)
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableTimes(
          "t",
          Array(3_723_000_000L, 0L, 86_399_999_999L),
          present,
        ),
      ),
      1,
    )
    table.collect().toVector match
      case Vector(first, second, third) =>
        first.cells shouldBe Vector(Cell.Time(3_723_000_000L))
        second.cells shouldBe Vector(Cell.Null)
        third.cells shouldBe Vector(Cell.Time(86_399_999_999L))
      case other => fail(s"expected 3 rows, found ${other.size}")
    table.collectColumns() match
      case Vector(batch) =>
        batch.times(0) should contain theSameElementsInOrderAs
          Array(3_723_000_000L, 0L, 86_399_999_999L)
        batch.presence(0) should contain theSameElementsInOrderAs present
      case other => fail(s"expected 1 batch, found ${other.size}")
  }

  it should "copy the caller's array" in {
    val micros = Array(3L, 4L)
    val table = DatasetPlans.ofColumns(Vector(WideInput.times("t", micros)), 1)
    micros(0) = 9L
    table.collect().toVector match
      case Vector(first, second) =>
        first.cells shouldBe Vector(Cell.Time(3L))
        second.cells shouldBe Vector(Cell.Time(4L))
      case other => fail(s"expected 2 rows, found ${other.size}")
  }

  "out-of-range times" should "be refused at build" in {
    val negative = the[IllegalArgumentException] thrownBy {
      val _ = WideInput.times("t", Array(-1L))
    }
    negative.getMessage should include("outside 0..86399999999")
    val tooLate = the[IllegalArgumentException] thrownBy {
      val _ = WideInput.times("t", Array(86_400_000_000L))
    }
    tooLate.getMessage should include("outside 0..86399999999")
    val nullable = the[IllegalArgumentException] thrownBy {
      val _ = WideInput.nullableTimes("t", Array(86_400_000_000L), Array(true))
    }
    nullable.getMessage should include("outside 0..86399999999")
    val nullSlot = WideInput.nullableTimes("t", Array(86_400_000_000L), Array(false))
    DatasetPlans.ofColumns(Vector(nullSlot), 1).collect().map(_.cells).toVector shouldBe
      Vector(Vector(Cell.Null))
    val column = the[IllegalArgumentException] thrownBy {
      val _ = TimeColumn.of(Array(-1L), Validity.allValid(1), 1)
    }
    column.getMessage should include("outside 0..86399999999")
    val literal = the[IllegalArgumentException] thrownBy {
      val _ = ColumnLiteral.Time(86_400_000_000L).kind
    }
    literal.getMessage should include("outside 0..86399999999")
    val listed = the[IllegalArgumentException] thrownBy {
      val _ = ColumnLiteral.Times(Vector(0L, -5L)).kind
    }
    listed.getMessage should include("outside 0..86399999999")
    val compare = the[IllegalArgumentException] thrownBy {
      val _ = ColumnCompare(CompareOp.Gt, ColumnLiteral.Time(86_400_000_000L))
    }
    compare.getMessage should include("outside 0..86399999999")
  }

  "time text" should "parse optional fractions and format only a non-zero one" in {
    DateRule.parseTime("00:00:00") shouldBe Some(0L)
    DateRule.parseTime("01:02:03") shouldBe Some(3_723_000_000L)
    DateRule.parseTime("01:02:03.5") shouldBe Some(3_723_500_000L)
    DateRule.parseTime("23:59:59.999999") shouldBe Some(86_399_999_999L)
    DateRule.parseTime("24:00:00").isEmpty shouldBe true
    DateRule.parseTime("1:02:03").isEmpty shouldBe true
    DateRule.parseTime("01:02:03.1234567").isEmpty shouldBe true
    DateRule.parseTime("01:02:03.").isEmpty shouldBe true
    DateRule.timeText(0L) shouldBe Some("00:00:00")
    DateRule.timeText(3_723_000_000L) shouldBe Some("01:02:03")
    DateRule.timeText(3_723_500_000L) shouldBe Some("01:02:03.500000")
    DateRule.timeText(86_399_999_999L) shouldBe Some("23:59:59.999999")
    DateRule.timeText(86_400_000_000L).isEmpty shouldBe true
  }

  "time" should "agree only with its own kind" in {
    Schema.sameKind(ColumnKind.Time, ColumnKind.Time) shouldBe true
    Schema.sameKind(ColumnKind.Time, ColumnKind.Date) shouldBe false
    Schema.sameKind(ColumnKind.Time, ColumnKind.Timestamp) shouldBe false
    Schema.sameKind(ColumnKind.Time, ColumnKind.Int64) shouldBe false
  }

  "a time compare" should "keep ordered microseconds and drop a null" in {
    val table = times(
      Array(0L, 3_723_000_000L, 86_399_999_999L, 0L),
      Array(true, true, true, false),
      Array(1, 2, 3, 4),
    )
    ordered(
      table.filterColumn(0, ColumnCompare(CompareOp.Ge, ColumnLiteral.Time(3_723_000_000L))),
    ) shouldBe List(
      Vector(Cell.Time(3_723_000_000L), Cell.Int32(2)),
      Vector(Cell.Time(86_399_999_999L), Cell.Int32(3)),
    )
    ordered(
      table.filterColumn(
        0,
        ColumnCompare(
          CompareOp.Eq,
          ColumnLiteral.Times(Vector(0L, 86_399_999_999L)),
        ),
      ),
    ) shouldBe List(
      Vector(Cell.Time(0L), Cell.Int32(1)),
      Vector(Cell.Time(86_399_999_999L), Cell.Int32(3)),
    )
  }

  "a time pattern" should "not be an ordered compare" in {
    ColumnCompare(CompareOp.Like, ColumnLiteral.Time(1L)).allows(ColumnKind.Time) shouldBe false
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = ColumnCompare(CompareOp.Like, ColumnLiteral.Time(1L)).keep(Cell.Time(1L))
    }
    thrown.getMessage should include("does not apply")
    thrown.getMessage should include("Time")
  }

  "a time sort" should "order microseconds and leave nulls last" in {
    val table = times(
      Array(3_723_000_000L, 0L, 3_723_000_000L, 0L),
      Array(true, true, true, false),
      Array(0, 1, 2, 3),
    )
    ordered(table.sortColumn(0, descending = false)) shouldBe List(
      Vector(Cell.Time(0L), Cell.Int32(1)),
      Vector(Cell.Time(3_723_000_000L), Cell.Int32(0)),
      Vector(Cell.Time(3_723_000_000L), Cell.Int32(2)),
      Vector(Cell.Null, Cell.Int32(3)),
    )
    ordered(table.sortColumn(0, descending = true)) shouldBe List(
      Vector(Cell.Time(3_723_000_000L), Cell.Int32(0)),
      Vector(Cell.Time(3_723_000_000L), Cell.Int32(2)),
      Vector(Cell.Time(0L), Cell.Int32(1)),
      Vector(Cell.Null, Cell.Int32(3)),
    )
  }

  "grouping a time" should "sum the int measure and keep a null key" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableTimes(
          "t",
          Array(3_723_000_000L, 3_723_000_000L, 0L, 0L),
          Array(true, true, true, false),
        ),
        WideInput.ints("n", Array(10, 20, 5, 7)),
      ),
      1,
    )
    gathered(table.groupColumns(Vector(0), Vector(Measure.Sum(1)))) shouldBe Set(
      Vector(Cell.Time(3_723_000_000L), Cell.Int64(2L), Cell.Int64(30L)),
      Vector(Cell.Time(0L), Cell.Int64(1L), Cell.Int64(5L)),
      Vector(Cell.Null, Cell.Int64(1L), Cell.Int64(7L)),
    )
  }

  "min and max of a time" should "emit count without a sum" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 1, 2)),
        WideInput.nullableTimes(
          "t",
          Array(86_399_999_999L, 0L, 0L, 3_723_000_000L),
          Array(true, true, false, true),
        ),
      ),
      1,
    )
    gathered(table.groupColumns(0, 1)) shouldBe Set(
      Vector(Cell.Int32(1), Cell.Int64(3L), Cell.Time(0L), Cell.Time(86_399_999_999L)),
      Vector(Cell.Int32(2), Cell.Int64(1L), Cell.Time(3_723_000_000L), Cell.Time(3_723_000_000L)),
    )
  }

  "a time min" should "group through the list fold" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableTimes(
          "t",
          Array(0L, 0L, 3_723_000_000L, 0L),
          Array(true, true, true, false),
        ),
        WideInput.times("v", Array(86_399_999_999L, 500_000L, 3_723_000_000L, 0L)),
      ),
      1,
    )
    gathered(table.groupColumns(Vector(0), Vector(Measure.Min(1)))) shouldBe Set(
      Vector(Cell.Time(0L), Cell.Int64(2L), Cell.Time(500_000L)),
      Vector(Cell.Time(3_723_000_000L), Cell.Int64(1L), Cell.Time(3_723_000_000L)),
      Vector(Cell.Null, Cell.Int64(1L), Cell.Time(0L)),
    )
  }

  "a sum of a time" should "refuse by name" in {
    val table = DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1)), WideInput.times("t", Array(1L))),
      1,
    )
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = table.groupColumns(Vector(0), Vector(Measure.Sum(1)))
    }
    thrown.getMessage should include("Time")
    val summed = the[IllegalArgumentException] thrownBy {
      val _ = WindowFn.outputKind(WindowFn.Sum(0), Vector(ColumnField("t", ColumnKind.Time)))
    }
    summed.getMessage should include("sum of Time")
    val averaged = the[IllegalArgumentException] thrownBy {
      val _ = WindowFn.outputKind(WindowFn.Avg(0), Vector(ColumnField("t", ColumnKind.Time)))
    }
    averaged.getMessage should include("avg of Time")
  }

  "distinct times" should "skip nulls" in {
    val table = times(
      Array(3_723_000_000L, 3_723_000_000L, 0L, 0L),
      Array(true, true, true, false),
      Array(0, 1, 2, 3),
    )
    table.countDistinctColumn(0) shouldBe 2L
    val grouped = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 1, 1)),
        WideInput.ints("n", Array(10, 20, 30, 40)),
        WideInput.nullableTimes(
          "t",
          Array(3_723_000_000L, 3_723_000_000L, 0L, 0L),
          Array(true, true, true, false),
        ),
      ),
      1,
    )
    gathered(grouped.groupDistinct(0, 1, 2)) shouldBe Set(
      Vector(
        Cell.Int32(1),
        Cell.Int64(4L),
        Cell.Int64(100L),
        Cell.Int32(10),
        Cell.Int32(40),
        Cell.Int64(2L),
      ),
    )
  }

  "a time key" should "join and skip a null key" in {
    val left = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableTimes(
          "k",
          Array(3_723_000_000L, 3_723_000_000L, 0L, 0L),
          Array(true, true, true, false),
        ),
        WideInput.ints("a", Array(10, 11, 20, 30)),
      ),
      1,
    )
    val right = DatasetPlans.ofColumns(
      Vector(
        WideInput.times("k", Array(0L, 3_723_000_000L)),
        WideInput.ints("b", Array(100, 200)),
      ),
      1,
    )
    gathered(left.joinColumns(right, 0, 0)) shouldBe Set(
      Vector(Cell.Time(3_723_000_000L), Cell.Int32(10), Cell.Int32(200)),
      Vector(Cell.Time(3_723_000_000L), Cell.Int32(11), Cell.Int32(200)),
      Vector(Cell.Time(0L), Cell.Int32(20), Cell.Int32(100)),
    )
  }

  "writers" should "carry a time column through CSV and NDJSON with the pinned text form" in {
    val present = Array(true, true, false)
    // The id column keeps the null-time row from becoming an empty CSV line, which the scanner
    // skips; the time null itself still rides both formats.
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3)),
        WideInput.nullableTimes(
          "t",
          Array(0L, 3_723_500_000L, 0L),
          present,
        ),
      ),
      1,
    )
    val schema =
      Vector(ColumnField("id", ColumnKind.Int32), ColumnField("t", ColumnKind.Time))
    val expected = Vector(
      Vector(Cell.Int32(1), Cell.Time(0L)),
      Vector(Cell.Int32(2), Cell.Time(3_723_500_000L)),
      Vector(Cell.Int32(3), Cell.Null),
    )
    val csv = new ByteArrayOutputStream
    CsvWriter.write(table, csv, ',', false)
    val csvText = csv.toString(StandardCharsets.UTF_8)
    csvText should include("00:00:00")
    csvText should include("01:02:03.500000")
    csvText should not include "01:02:03.000000"
    CsvReader
      .read(new ByteArrayInputStream(csv.toByteArray), schema, ',', false, None)
      .collect()
      .map(_.cells)
      .toVector shouldBe expected
    val json = new ByteArrayOutputStream
    NdjsonWriter.write(table, json)
    val jsonText = json.toString(StandardCharsets.UTF_8)
    jsonText should include("\"00:00:00\"")
    jsonText should include("\"01:02:03.500000\"")
    NdjsonReader
      .read(new ByteArrayInputStream(json.toByteArray), schema, None)
      .collect()
      .map(_.cells)
      .toVector shouldBe expected
  }

  "a csv read" should "parse time text with an optional fraction" in {
    val rows = CsvReader
      .read(
        new ByteArrayInputStream(
          "00:00:00\n23:59:59.999999\n01:02:03.5\n".getBytes(StandardCharsets.UTF_8),
        ),
        Vector(ColumnField("t", ColumnKind.Time)),
        ',',
        false,
        None,
      )
      .collect()
      .map(_.cells)
      .toVector
    rows shouldBe Vector(
      Vector(Cell.Time(0L)),
      Vector(Cell.Time(86_399_999_999L)),
      Vector(Cell.Time(3_723_500_000L)),
    )
  }

  "a text read" should "refuse an out-of-range or malformed time" in {
    val csvOut = the[IllegalArgumentException] thrownBy {
      CsvReader
        .read(
          new ByteArrayInputStream("24:00:00\n".getBytes(StandardCharsets.UTF_8)),
          Vector(ColumnField("t", ColumnKind.Time)),
          ',',
          false,
          None,
        )
        .collect()
    }
    csvOut.getMessage should include("not a TIME")
    val csvShape = the[IllegalArgumentException] thrownBy {
      CsvReader
        .read(
          new ByteArrayInputStream("1:02:03\n".getBytes(StandardCharsets.UTF_8)),
          Vector(ColumnField("t", ColumnKind.Time)),
          ',',
          false,
          None,
        )
        .collect()
    }
    csvShape.getMessage should include("not a TIME")
    val jsonOut = the[IllegalArgumentException] thrownBy {
      NdjsonReader
        .read(
          new ByteArrayInputStream("{\"t\":\"25:00:00\"}\n".getBytes(StandardCharsets.UTF_8)),
          Vector(ColumnField("t", ColumnKind.Time)),
          None,
        )
        .collect()
    }
    jsonOut.getMessage should include("not a TIME")
  }

  "Parquet" should "write and read a TIME column and map every TIME leaf" in {
    val table = DatasetPlans.ofColumns(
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
    val path = Files.createTempFile("scarlet-time-parquet", ".parquet")
    try
      ParquetWriter.write(table, path, 16)
      ParquetReader
        .read(
          path,
          Vector(ColumnField("id", ColumnKind.Int32), ColumnField("t", ColumnKind.Time)),
        )
        .collect()
        .map(_.cells)
        .toVector shouldBe Vector(
        Vector(Cell.Int32(1), Cell.Time(0L)),
        Vector(Cell.Int32(2), Cell.Time(3_723_500_000L)),
        Vector(Cell.Int32(3), Cell.Null),
      )
    finally Files.deleteIfExists(path)
    val millis = LeafSchema(
      "t",
      ParquetFormat.TypeInt32,
      optional = true,
      None,
      Some(ParquetFormat.ConvertedTimeMillis),
      None,
      None,
      None,
      None,
    )
    val micros = LeafSchema(
      "t",
      ParquetFormat.TypeInt64,
      optional = true,
      None,
      Some(ParquetFormat.ConvertedTimeMicros),
      None,
      None,
      None,
      None,
    )
    val logical = LeafSchema(
      "t",
      ParquetFormat.TypeInt64,
      optional = true,
      None,
      None,
      Some(ParquetFormat.LogicalTime),
      None,
      None,
      Some(ParquetFormat.UnitMicros),
    )
    millis.kind shouldBe ColumnKind.Time
    millis.timeMillis shouldBe true
    micros.kind shouldBe ColumnKind.Time
    micros.timeMillis shouldBe false
    logical.kind shouldBe ColumnKind.Time
    logical.timeMillis shouldBe false
    val nanos = LeafSchema(
      "t",
      ParquetFormat.TypeInt64,
      optional = false,
      None,
      None,
      Some(ParquetFormat.LogicalTime),
      None,
      None,
      Some(ParquetFormat.UnitNanos),
    )
    nanos.kind match
      case ColumnKind.Unsupported(reason) => reason should include("TIME(NANOS)")
      case other => fail(s"expected an unsupported kind, got $other")
  }

  "spill" should "write a time column and read it back" in {
    val column = TimeColumn.of(Array(0L, 86_399_999_999L), Validity.allValid(2), 2)
    val batch = new ColumnBatch(Vector(LogicalType.Time), Vector(column), 2)
    val dir = Files.createTempDirectory("scarlet-time-spill")
    val store = SpillStore.open(dir)
    try
      val file = store.write(Vector(batch))
      SpillStore.listForTest(dir).nonEmpty shouldBe true
      val read = file.read()
      read should have length 1
      Check.at(Check.first(read).columns, 0) match
        case spilled: TimeColumn =>
          spilled.values(0) shouldBe 0L
          spilled.values(1) shouldBe 86_399_999_999L
          spilled.isValid(0) shouldBe true
          spilled.isValid(1) shouldBe true
        case other => fail(s"expected Time, got ${other.logicalType}")
    finally
      store.close()
      SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
      Files.deleteIfExists(dir)
  }

  private def times(
      micros: Array[Long],
      present: Array[Boolean],
      ids: Array[Int],
  ): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableTimes("t", micros, present),
        WideInput.ints("id", ids),
      ),
      1,
    )

  private def ordered(table: Dataset[Row]): List[Vector[Cell]] =
    table.collect().toList.map(_.cells)

  private def gathered(table: Dataset[Row]): Set[Vector[Cell]] =
    table.collect().map(_.cells).toSet

end TestTimeKinds
