package com.ewoodbury.scarlet.parquet

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}
import java.nio.file.Files

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.io.{CsvReader, CsvWriter, NdjsonWriter}

/**
 * DATE is days since 1970-01-01. TIMESTAMP is microseconds since 1970-01-01T00:00:00 and has no
 * zone. Both round-trip through collect, and the operations a later stage owns refuse by name.
 */
class TestTemporalKinds extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  "a date column" should "round-trip days and a null slot of zero" in {
    val present = Array(true, false, true)
    val table = DistCollection.ofColumns(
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
    val table = DistCollection.ofColumns(Vector(WideInput.dates("d", days)), 1)
    days(0) = 9
    table.collect().toVector match
      case Vector(first, second) =>
        first.cells shouldBe Vector(Cell.Date(4))
        second.cells shouldBe Vector(Cell.Date(5))
      case other => fail(s"expected 2 rows, found ${other.size}")
  }

  "a timestamp column" should "round-trip microseconds and a null slot of zero" in {
    val present = Array(true, false)
    val table = DistCollection.ofColumns(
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
    val table = DistCollection.ofColumns(Vector(WideInput.timestamps("t", micros)), 1)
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

  "grouping a date" should "refuse by name" in {
    val table = DistCollection.ofColumns(
      Vector(WideInput.dates("d", Array(1, 2)), WideInput.ints("n", Array(10, 20))),
      1,
    )
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = table.groupColumns(Vector(0), Vector(Measure.Sum(1))).collect()
    }
    thrown.getMessage should include("Date")
  }

  "grouping a timestamp" should "refuse by name" in {
    val table = DistCollection.ofColumns(
      Vector(WideInput.timestamps("t", Array(1L, 2L)), WideInput.ints("n", Array(10, 20))),
      1,
    )
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = table.groupColumns(Vector(0), Vector(Measure.Sum(1))).collect()
    }
    thrown.getMessage should include("Timestamp")
  }

  "writers" should "refuse a date by name" in {
    val table = DistCollection.ofColumns(Vector(WideInput.dates("d", Array(1))), 1)
    val csv = the[IllegalArgumentException] thrownBy {
      CsvWriter.write(table, new ByteArrayOutputStream, ',', false)
    }
    csv.getMessage should include("Date")
    val json = the[IllegalArgumentException] thrownBy {
      NdjsonWriter.write(table, new ByteArrayOutputStream)
    }
    json.getMessage should include("Date")
    val parquet = the[IllegalArgumentException] thrownBy {
      ParquetWriter.write(table, new ByteArrayOutputStream, 16)
    }
    parquet.getMessage should include("Date")
    val buffer = the[IllegalArgumentException] thrownBy {
      ColumnBuffer.of(ColumnField("d", ColumnKind.Date))
    }
    buffer.getMessage should include("Date")
  }

  it should "refuse a timestamp by name" in {
    val table = DistCollection.ofColumns(Vector(WideInput.timestamps("t", Array(1L))), 1)
    val csv = the[IllegalArgumentException] thrownBy {
      CsvWriter.write(table, new ByteArrayOutputStream, ',', false)
    }
    csv.getMessage should include("Timestamp")
    val json = the[IllegalArgumentException] thrownBy {
      NdjsonWriter.write(table, new ByteArrayOutputStream)
    }
    json.getMessage should include("Timestamp")
    val parquet = the[IllegalArgumentException] thrownBy {
      ParquetWriter.write(table, new ByteArrayOutputStream, 16)
    }
    parquet.getMessage should include("Timestamp")
  }

  "a csv read" should "refuse a date schema by name" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      CsvReader.read(
        new ByteArrayInputStream(Array.emptyByteArray),
        Vector(ColumnField("d", ColumnKind.Date)),
        1,
        ',',
        false,
        None,
      )
    }
    thrown.getMessage should include("Date")
  }

  "spill" should "refuse a date column and publish no file" in {
    val column = DateColumn.of(Array(1, 2), Validity.allValid(2), 2)
    val batch = new ColumnBatch(Vector(LogicalType.Date), Vector(column), 2)
    val dir = Files.createTempDirectory("scarlet-date-spill")
    val store = SpillStore.open(dir)
    try
      val thrown = the[IllegalArgumentException] thrownBy store.write(Vector(batch))
      thrown.getMessage should include("Date")
      SpillStore.listForTest(dir).isEmpty shouldBe true
    finally
      store.close()
      SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
      Files.deleteIfExists(dir)
  }

  it should "refuse a timestamp column and publish no file" in {
    val column = TimestampColumn.of(Array(1L), Validity.allValid(1), 1)
    val batch = new ColumnBatch(Vector(LogicalType.Timestamp), Vector(column), 1)
    val dir = Files.createTempDirectory("scarlet-timestamp-spill")
    val store = SpillStore.open(dir)
    try
      val thrown = the[IllegalArgumentException] thrownBy store.write(Vector(batch))
      thrown.getMessage should include("Timestamp")
      SpillStore.listForTest(dir).isEmpty shouldBe true
    finally
      store.close()
      SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
      Files.deleteIfExists(dir)
  }

  "an empty date payload" should "join on an int key to no rows" in {
    val left = DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array.emptyIntArray),
        WideInput.dates("d", Array.emptyIntArray),
      ),
      1,
    )
    val right = DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array.emptyIntArray),
        WideInput.ints("n", Array.emptyIntArray),
      ),
      1,
    )
    left.joinColumns(right, 0, 0).collect().toVector.isEmpty shouldBe true
  }
