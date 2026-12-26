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
import com.ewoodbury.scarlet.parquet.internal.{
  ColumnBuffer,
  DateBuffer,
  LeafSchema,
  ParquetFormat,
  TimestampBuffer,
}
import com.ewoodbury.scarlet.support.Check

/**
 * DATE is days since 1970-01-01. TIMESTAMP is microseconds since 1970-01-01T00:00:00 and has no
 * zone. Both round-trip through collect. Compare, sort, group, join, min, and max use the int and
 * long paths. Sum and average still refuse by name; the writers, readers, and spill carry both.
 */
class TestTemporalKinds extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  "a date column" should "round-trip days and a null slot of zero" in {
    val present = Array(true, false, true)
    val table = DatasetPlans.ofColumns(
      Vector(WideInput.nullableDates("d", Array(0, 0, -1), present)),
      1,
    )
    table.collect().toVector match
      case Vector(first, second, third) =>
        first.cells shouldBe Vector(Cell.Date(0))
        second.cells shouldBe Vector(Cell.Null)
        third.cells shouldBe Vector(Cell.Date(-1))
      case other => fail(s"expected 3 rows, found ${other.size}")
    table.collectColumns() match
      case Vector(batch) =>
        batch.dates(0) should contain theSameElementsInOrderAs Array(0, 0, -1)
        batch.presence(0) should contain theSameElementsInOrderAs present
      case other => fail(s"expected 1 batch, found ${other.size}")
  }

  it should "copy the caller's array" in {
    val days = Array(4, 5)
    val table = DatasetPlans.ofColumns(Vector(WideInput.dates("d", days)), 1)
    days(0) = 9
    table.collect().toVector match
      case Vector(first, second) =>
        first.cells shouldBe Vector(Cell.Date(4))
        second.cells shouldBe Vector(Cell.Date(5))
      case other => fail(s"expected 2 rows, found ${other.size}")
  }

  "a timestamp column" should "round-trip microseconds and a null slot of zero" in {
    val present = Array(true, false)
    val table = DatasetPlans.ofColumns(
      Vector(WideInput.nullableTimestamps("t", Array(1_000_000L, 0L), present)),
      1,
    )
    table.collect().toVector match
      case Vector(first, second) =>
        first.cells shouldBe Vector(Cell.Timestamp(1_000_000L))
        second.cells shouldBe Vector(Cell.Null)
      case other => fail(s"expected 2 rows, found ${other.size}")
    table.collectColumns() match
      case Vector(batch) =>
        batch.timestamps(0) should contain theSameElementsInOrderAs Array(1_000_000L, 0L)
        batch.presence(0) should contain theSameElementsInOrderAs present
      case other => fail(s"expected 1 batch, found ${other.size}")
  }

  it should "copy the caller's array" in {
    val micros = Array(3L, 4L)
    val table = DatasetPlans.ofColumns(Vector(WideInput.timestamps("t", micros)), 1)
    micros(0) = 9L
    table.collect().toVector match
      case Vector(first, second) =>
        first.cells shouldBe Vector(Cell.Timestamp(3L))
        second.cells shouldBe Vector(Cell.Timestamp(4L))
      case other => fail(s"expected 2 rows, found ${other.size}")
  }

  "date and timestamp" should "agree only with their own kind" in {
    Schema.sameKind(ColumnKind.Date, ColumnKind.Date) shouldBe true
    Schema.sameKind(ColumnKind.Timestamp, ColumnKind.Timestamp) shouldBe true
    Schema.sameKind(ColumnKind.Date, ColumnKind.Timestamp) shouldBe false
    Schema.sameKind(ColumnKind.Date, ColumnKind.Int32) shouldBe false
  }

  "a date compare" should "keep ordered days and drop a null" in {
    val table = dates(
      Array(-2, 0, 3, 0),
      Array(true, true, true, false),
      Array(1, 2, 3, 4),
    )
    ordered(table.filterColumn(0, ColumnCompare(CompareOp.Gt, ColumnLiteral.Date(0)))) shouldBe
      List(Vector(Cell.Date(3), Cell.Int32(3)))
    ordered(table.filterColumn(0, ColumnCompare(CompareOp.Lt, ColumnLiteral.Date(0)))) shouldBe
      List(Vector(Cell.Date(-2), Cell.Int32(1)))
    ordered(
      table.filterColumn(0, ColumnCompare(CompareOp.Eq, ColumnLiteral.Dates(Vector(-2, 3)))),
    ) shouldBe List(
      Vector(Cell.Date(-2), Cell.Int32(1)),
      Vector(Cell.Date(3), Cell.Int32(3)),
    )
  }

  "a timestamp compare" should "keep ordered microseconds and drop a null" in {
    val table = timestamps(
      Array(-2L, 0L, 3L, 0L),
      Array(true, true, true, false),
      Array(1, 2, 3, 4),
    )
    ordered(
      table.filterColumn(0, ColumnCompare(CompareOp.Ge, ColumnLiteral.Timestamp(0L))),
    ) shouldBe List(
      Vector(Cell.Timestamp(0L), Cell.Int32(2)),
      Vector(Cell.Timestamp(3L), Cell.Int32(3)),
    )
    ordered(
      table.filterColumn(
        0,
        ColumnCompare(CompareOp.Eq, ColumnLiteral.Timestamps(Vector(-2L, 3L))),
      ),
    ) shouldBe List(
      Vector(Cell.Timestamp(-2L), Cell.Int32(1)),
      Vector(Cell.Timestamp(3L), Cell.Int32(3)),
    )
  }

  "a date pattern" should "not be an ordered compare" in {
    ColumnCompare(CompareOp.Like, ColumnLiteral.Date(1)).allows(ColumnKind.Date) shouldBe false
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = ColumnCompare(CompareOp.Like, ColumnLiteral.Date(1)).keep(Cell.Date(1))
    }
    thrown.getMessage should include("does not apply")
    thrown.getMessage should include("Date")
  }

  "a date sort" should "order signed days and leave nulls last" in {
    val table = dates(
      Array(1, -5, 1, 0),
      Array(true, true, true, false),
      Array(0, 1, 2, 3),
    )
    ordered(table.sortColumn(0, descending = false)) shouldBe List(
      Vector(Cell.Date(-5), Cell.Int32(1)),
      Vector(Cell.Date(1), Cell.Int32(0)),
      Vector(Cell.Date(1), Cell.Int32(2)),
      Vector(Cell.Null, Cell.Int32(3)),
    )
    ordered(table.sortColumn(0, descending = true)) shouldBe List(
      Vector(Cell.Date(1), Cell.Int32(0)),
      Vector(Cell.Date(1), Cell.Int32(2)),
      Vector(Cell.Date(-5), Cell.Int32(1)),
      Vector(Cell.Null, Cell.Int32(3)),
    )
  }

  "a timestamp sort" should "order signed microseconds and leave nulls last" in {
    val table = timestamps(
      Array(1L, -5L, 1L, 0L),
      Array(true, true, true, false),
      Array(0, 1, 2, 3),
    )
    ordered(table.sortColumn(0, descending = false)) shouldBe List(
      Vector(Cell.Timestamp(-5L), Cell.Int32(1)),
      Vector(Cell.Timestamp(1L), Cell.Int32(0)),
      Vector(Cell.Timestamp(1L), Cell.Int32(2)),
      Vector(Cell.Null, Cell.Int32(3)),
    )
    ordered(table.sortColumn(0, descending = true)) shouldBe List(
      Vector(Cell.Timestamp(1L), Cell.Int32(0)),
      Vector(Cell.Timestamp(1L), Cell.Int32(2)),
      Vector(Cell.Timestamp(-5L), Cell.Int32(1)),
      Vector(Cell.Null, Cell.Int32(3)),
    )
  }

  "grouping a date" should "sum the int measure and keep a null key" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableDates("d", Array(1, 1, -3, 0), Array(true, true, true, false)),
        WideInput.ints("n", Array(10, 20, 5, 7)),
      ),
      1,
    )
    gathered(table.groupColumns(Vector(0), Vector(Measure.Sum(1)))) shouldBe Set(
      Vector(Cell.Date(1), Cell.Int64(2L), Cell.Int64(30L)),
      Vector(Cell.Date(-3), Cell.Int64(1L), Cell.Int64(5L)),
      Vector(Cell.Null, Cell.Int64(1L), Cell.Int64(7L)),
    )
  }

  "grouping a timestamp" should "sum the int measure and keep a null key" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableTimestamps("t", Array(1L, 1L, -3L, 0L), Array(true, true, true, false)),
        WideInput.ints("n", Array(10, 20, 5, 7)),
      ),
      1,
    )
    gathered(table.groupColumns(Vector(0), Vector(Measure.Sum(1)))) shouldBe Set(
      Vector(Cell.Timestamp(1L), Cell.Int64(2L), Cell.Int64(30L)),
      Vector(Cell.Timestamp(-3L), Cell.Int64(1L), Cell.Int64(5L)),
      Vector(Cell.Null, Cell.Int64(1L), Cell.Int64(7L)),
    )
  }

  "min and max of a date" should "emit count without a sum" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 1, 2)),
        WideInput.nullableDates("d", Array(5, -2, 0, 4), Array(true, true, false, true)),
      ),
      1,
    )
    gathered(table.groupColumns(0, 1)) shouldBe Set(
      Vector(Cell.Int32(1), Cell.Int64(3L), Cell.Date(-2), Cell.Date(5)),
      Vector(Cell.Int32(2), Cell.Int64(1L), Cell.Date(4), Cell.Date(4)),
    )
  }

  "min and max of a timestamp" should "emit count without a sum" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1)),
        WideInput.timestamps("t", Array(8L, -4L)),
      ),
      1,
    )
    gathered(table.groupColumns(0, 1)) shouldBe Set(
      Vector(Cell.Int32(1), Cell.Int64(2L), Cell.Timestamp(-4L), Cell.Timestamp(8L)),
    )
  }

  "a date min" should "group through the list fold" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableDates("d", Array(1, 1, -4, 0), Array(true, true, true, false)),
        WideInput.dates("v", Array(5, -2, 3, 9)),
      ),
      1,
    )
    gathered(table.groupColumns(Vector(0), Vector(Measure.Min(1)))) shouldBe Set(
      Vector(Cell.Date(1), Cell.Int64(2L), Cell.Date(-2)),
      Vector(Cell.Date(-4), Cell.Int64(1L), Cell.Date(3)),
      Vector(Cell.Null, Cell.Int64(1L), Cell.Date(9)),
    )
  }

  "two temporal keys" should "group an int measure" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.dates("d", Array(1, 1, 1)),
        WideInput.timestamps("t", Array(10L, 10L, 11L)),
        WideInput.ints("n", Array(4, 6, 1)),
      ),
      1,
    )
    gathered(table.groupColumns(0, 1, 2)) shouldBe Set(
      Vector(
        Cell.Date(1),
        Cell.Timestamp(10L),
        Cell.Int64(2L),
        Cell.Int64(10L),
        Cell.Int32(4),
        Cell.Int32(6),
      ),
      Vector(
        Cell.Date(1),
        Cell.Timestamp(11L),
        Cell.Int64(1L),
        Cell.Int64(1L),
        Cell.Int32(1),
        Cell.Int32(1),
      ),
    )
  }

  "a sum of a date" should "refuse by name" in {
    val table = DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1)), WideInput.dates("d", Array(1))),
      1,
    )
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = table.groupColumns(Vector(0), Vector(Measure.Sum(1)))
    }
    thrown.getMessage should include("Date")
    val summed = the[IllegalArgumentException] thrownBy {
      val _ = WindowFn.outputKind(WindowFn.Sum(0), Vector(ColumnField("d", ColumnKind.Date)))
    }
    summed.getMessage should include("sum of Date")
    val averaged = the[IllegalArgumentException] thrownBy {
      val _ = WindowFn.outputKind(WindowFn.Avg(0), Vector(ColumnField("d", ColumnKind.Date)))
    }
    averaged.getMessage should include("avg of Date")
  }

  "a sum of a timestamp" should "refuse by name" in {
    val table = DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1)), WideInput.timestamps("t", Array(1L))),
      1,
    )
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = table.groupColumns(Vector(0), Vector(Measure.Sum(1)))
    }
    thrown.getMessage should include("Timestamp")
    val summed = the[IllegalArgumentException] thrownBy {
      val _ =
        WindowFn.outputKind(WindowFn.Sum(0), Vector(ColumnField("t", ColumnKind.Timestamp)))
    }
    summed.getMessage should include("sum of Timestamp")
  }

  "distinct dates" should "skip nulls" in {
    val table = dates(Array(1, 1, -4, 0), Array(true, true, true, false), Array(0, 1, 2, 3))
    table.countDistinctColumn(0) shouldBe 2L
    val grouped = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 1, 1)),
        WideInput.ints("n", Array(10, 20, 30, 40)),
        WideInput.nullableDates("d", Array(5, 5, -1, 0), Array(true, true, true, false)),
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

  "distinct timestamps" should "skip nulls" in {
    val table =
      timestamps(Array(5L, 5L, -1L, 0L), Array(true, true, true, false), Array(0, 1, 2, 3))
    table.countDistinctColumn(0) shouldBe 2L
  }

  "a date key" should "join and keep a pre-1970 day" in {
    val left = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableDates("k", Array(1, 1, -2, 0), Array(true, true, true, false)),
        WideInput.ints("a", Array(10, 11, 20, 30)),
      ),
      1,
    )
    val right = DatasetPlans.ofColumns(
      Vector(
        WideInput.dates("k", Array(1, -2, 9)),
        WideInput.ints("b", Array(100, 200, 300)),
      ),
      1,
    )
    gathered(left.joinColumns(right, 0, 0)) shouldBe Set(
      Vector(Cell.Date(1), Cell.Int32(10), Cell.Int32(100)),
      Vector(Cell.Date(1), Cell.Int32(11), Cell.Int32(100)),
      Vector(Cell.Date(-2), Cell.Int32(20), Cell.Int32(200)),
    )
  }

  "a timestamp key" should "join and keep a pre-1970 instant" in {
    val left = DatasetPlans.ofColumns(
      Vector(
        WideInput.timestamps("k", Array(-8L, 4L)),
        WideInput.ints("a", Array(1, 2)),
      ),
      1,
    )
    val right = DatasetPlans.ofColumns(
      Vector(
        WideInput.timestamps("k", Array(4L, -8L)),
        WideInput.ints("b", Array(20, 10)),
      ),
      1,
    )
    gathered(left.joinColumns(right, 0, 0)) shouldBe Set(
      Vector(Cell.Timestamp(-8L), Cell.Int32(1), Cell.Int32(10)),
      Vector(Cell.Timestamp(4L), Cell.Int32(2), Cell.Int32(20)),
    )
  }

  "an int key" should "keep a date payload" in {
    val left = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2)),
        WideInput.dates("d", Array(7, -1)),
      ),
      1,
    )
    val right = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1)),
        WideInput.ints("n", Array(8)),
      ),
      1,
    )
    gathered(left.joinColumns(right, 0, 0)) shouldBe Set(
      Vector(Cell.Int32(1), Cell.Date(7), Cell.Int32(8)),
    )
  }

  "writers" should "carry a date column through CSV, NDJSON, Parquet, and the buffer" in {
    val present = Array(true, false, true)
    // The id column keeps the null-date row from becoming an empty CSV line, which the
    // scanner skips; the date null itself still rides every format.
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3)),
        WideInput.nullableDates("d", Array(1, 0, -1), present),
      ),
      1,
    )
    val schema =
      Vector(ColumnField("id", ColumnKind.Int32), ColumnField("d", ColumnKind.Date))
    val expected = Vector(
      Vector(Cell.Int32(1), Cell.Date(1)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Date(-1)),
    )
    val csv = new ByteArrayOutputStream
    CsvWriter.write(table, csv, ',', false)
    CsvReader
      .read(new ByteArrayInputStream(csv.toByteArray), schema, ',', false, None)
      .collect()
      .map(_.cells)
      .toVector shouldBe expected
    val json = new ByteArrayOutputStream
    NdjsonWriter.write(table, json)
    NdjsonReader
      .read(new ByteArrayInputStream(json.toByteArray), schema, None)
      .collect()
      .map(_.cells)
      .toVector shouldBe expected
    val parquet = Files.createTempFile("scarlet-date-parquet", ".parquet")
    try
      ParquetWriter.write(table, parquet, 16)
      ParquetReader.read(parquet, schema).collect().map(_.cells).toVector shouldBe expected
    finally Files.deleteIfExists(parquet)
    ColumnBuffer.of(
      ColumnField("d", ColumnKind.Date),
      LeafSchema(
        "d",
        ParquetFormat.TypeInt32,
        optional = true,
        None,
        Some(ParquetFormat.ConvertedDate),
        None,
        None,
        None,
        None,
      ),
    ) shouldBe a[DateBuffer]
  }

  it should "carry a timestamp column through CSV, NDJSON, and Parquet" in {
    val present = Array(true, true, false)
    // As above: the id column keeps the null-timestamp row out of the scanner's empty-line skip.
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3)),
        WideInput.nullableTimestamps("t", Array(1_000_000L, -500_000L, 0L), present),
      ),
      1,
    )
    val schema =
      Vector(ColumnField("id", ColumnKind.Int32), ColumnField("t", ColumnKind.Timestamp))
    val expected = Vector(
      Vector(Cell.Int32(1), Cell.Timestamp(1_000_000L)),
      Vector(Cell.Int32(2), Cell.Timestamp(-500_000L)),
      Vector(Cell.Int32(3), Cell.Null),
    )
    val csv = new ByteArrayOutputStream
    CsvWriter.write(table, csv, ',', false)
    CsvReader
      .read(new ByteArrayInputStream(csv.toByteArray), schema, ',', false, None)
      .collect()
      .map(_.cells)
      .toVector shouldBe expected
    val json = new ByteArrayOutputStream
    NdjsonWriter.write(table, json)
    NdjsonReader
      .read(new ByteArrayInputStream(json.toByteArray), schema, None)
      .collect()
      .map(_.cells)
      .toVector shouldBe expected
    val parquet = Files.createTempFile("scarlet-timestamp-parquet", ".parquet")
    try
      ParquetWriter.write(table, parquet, 16)
      ParquetReader.read(parquet, schema).collect().map(_.cells).toVector shouldBe expected
    finally Files.deleteIfExists(parquet)
    ColumnBuffer.of(
      ColumnField("t", ColumnKind.Timestamp),
      LeafSchema(
        "t",
        ParquetFormat.TypeInt64,
        optional = true,
        None,
        Some(ParquetFormat.ConvertedTimestampMicros),
        None,
        None,
        None,
        None,
      ),
    ) shouldBe a[TimestampBuffer]
  }

  it should "scale a MILLIS timestamp buffer by an exact x1000" in {
    val buffer = ColumnBuffer.of(
      ColumnField("t", ColumnKind.Timestamp),
      LeafSchema(
        "t",
        ParquetFormat.TypeInt64,
        optional = true,
        None,
        Some(ParquetFormat.ConvertedTimestampMillis),
        None,
        None,
        None,
        None,
      ),
    )
    buffer shouldBe a[TimestampBuffer]
    buffer match
      case timestamp: TimestampBuffer =>
        timestamp.add(2L)
        timestamp.addAbsent()
        DatasetPlans
          .ofColumns(Vector(timestamp.input), 1)
          .collect()
          .map(_.cells)
          .toVector shouldBe
          Vector(Vector(Cell.Timestamp(2000L)), Vector(Cell.Null))
      case _ => fail("expected a TimestampBuffer")
  }

  "a csv read" should "carry a date schema's text into day counts" in {
    val rows = CsvReader
      .read(
        new ByteArrayInputStream("1970-01-02\n1969-12-31\n".getBytes(StandardCharsets.UTF_8)),
        Vector(ColumnField("d", ColumnKind.Date)),
        ',',
        false,
        None,
      )
      .collect()
      .map(_.cells)
      .toVector
    rows shouldBe Vector(Vector(Cell.Date(1)), Vector(Cell.Date(-1)))
  }

  "spill" should "write a date column and read it back" in {
    val column = DateColumn.of(Array(1, 2), Validity.allValid(2), 2)
    val batch = new ColumnBatch(Vector(LogicalType.Date), Vector(column), 2)
    val dir = Files.createTempDirectory("scarlet-date-spill")
    val store = SpillStore.open(dir)
    try
      val file = store.write(Vector(batch))
      SpillStore.listForTest(dir).nonEmpty shouldBe true
      val read = file.read()
      read should have length 1
      Check.at(Check.first(read).columns, 0) match
        case spilled: DateColumn =>
          spilled.values(0) shouldBe 1
          spilled.values(1) shouldBe 2
          spilled.isValid(0) shouldBe true
          spilled.isValid(1) shouldBe true
        case other => fail(s"expected Date, got ${other.logicalType}")
    finally
      store.close()
      SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
      Files.deleteIfExists(dir)
  }

  it should "write a timestamp column and read it back" in {
    val column = TimestampColumn.of(Array(1L), Validity.allValid(1), 1)
    val batch = new ColumnBatch(Vector(LogicalType.Timestamp), Vector(column), 1)
    val dir = Files.createTempDirectory("scarlet-timestamp-spill")
    val store = SpillStore.open(dir)
    try
      val file = store.write(Vector(batch))
      SpillStore.listForTest(dir).nonEmpty shouldBe true
      val read = file.read()
      read should have length 1
      Check.at(Check.first(read).columns, 0) match
        case spilled: TimestampColumn =>
          spilled.values(0) shouldBe 1L
          spilled.isValid(0) shouldBe true
        case other => fail(s"expected Timestamp, got ${other.logicalType}")
    finally
      store.close()
      SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
      Files.deleteIfExists(dir)
  }

  "an empty date payload" should "join on an int key to no rows" in {
    val left = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array.emptyIntArray),
        WideInput.dates("d", Array.emptyIntArray),
      ),
      1,
    )
    val right = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array.emptyIntArray),
        WideInput.ints("n", Array.emptyIntArray),
      ),
      1,
    )
    left.joinColumns(right, 0, 0).collect().toVector.isEmpty shouldBe true
  }

  private def dates(
      days: Array[Int],
      present: Array[Boolean],
      ids: Array[Int],
  ): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableDates("d", days, present),
        WideInput.ints("id", ids),
      ),
      1,
    )

  private def timestamps(
      micros: Array[Long],
      present: Array[Boolean],
      ids: Array[Int],
  ): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableTimestamps("t", micros, present),
        WideInput.ints("id", ids),
      ),
      1,
    )

  private def ordered(table: Dataset[Row]): List[Vector[Cell]] =
    table.collect().toList.map(_.cells)

  private def gathered(table: Dataset[Row]): Set[Vector[Cell]] =
    table.collect().map(_.cells).toSet
