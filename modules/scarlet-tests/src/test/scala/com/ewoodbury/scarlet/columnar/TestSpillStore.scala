package com.ewoodbury.scarlet.columnar
import java.nio.file.{Files, Path}
import java.nio.{ByteBuffer, ByteOrder}
import java.util.zip.CRC32

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.execution.SuiteFixtures.*
import com.ewoodbury.scarlet.support.Check

final class TestSpillStore extends AnyFunSuite with Matchers:

  private def corruptBatch(location: Path, batch: Int, count: Int): Unit =
    val bytes = Files.readAllBytes(location)
    val entry = SpillLayout.FooterEntryBytes
    val footerAt = bytes.length - 4 - count * entry
    val cursor = ByteBuffer
      .wrap(bytes, footerAt + batch * entry, entry)
      .order(ByteOrder.LITTLE_ENDIAN)
    val offset = cursor.getLong
    val length = cursor.getLong.toInt
    val at = offset.toInt + length / 2
    bytes(at) = (bytes(at) ^ 0xff).toByte
    Files.write(location, bytes)

  private def patchVersion(location: Path, version: Int): Unit =
    val bytes = Files.readAllBytes(location)
    val header = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)
    header.position(8)
    header.putInt(version)
    Files.write(location, bytes)

  private def tempDir(): Path =
    Files.createTempDirectory("scarlet-spill-test")

  private def withDir(body: Path => Unit): Unit =
    val dir = tempDir()
    try body(dir)
    finally
      SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
      Files.deleteIfExists(dir)

  private def intBatch(values: Seq[Int]): ColumnBatch =
    val column = Int32Column.of(values.toArray, Validity.allValid(values.length), values.length)
    new ColumnBatch(Vector(LogicalType.Int32), Vector(column), values.length)

  private def intPairBatch(rows: Seq[(Int, Int)]): ColumnBatch =
    val keys = Int32Column.of(rows.map(_._1).toArray, Validity.allValid(rows.length), rows.length)
    val values =
      Int64Column.of(rows.map(_._2.toLong).toArray, Validity.allValid(rows.length), rows.length)
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int64),
      Vector(keys, values),
      rows.length,
    )

  private def nullableIntBatch(rows: Seq[Option[Int]]): ColumnBatch =
    val words = Validity.allocate(rows.length)
    val values = new Array[Int](rows.length)
    rows.zipWithIndex.foreach { (row, index) =>
      row match
        case Some(value) =>
          values(index) = value
          Validity.setBit(words, index)
        case None => ()
    }
    val column = Int32Column.of(values, Validity.fromWords(words, rows.length), rows.length)
    new ColumnBatch(Vector(LogicalType.Int32), Vector(column), rows.length)

  private def stringPair(keys: Seq[Option[String]], values: Seq[Int]): ColumnBatch =
    val column = DictUtf8Column.fromNullable(keys)
    val ints = Int32Column.of(values.toArray, Validity.allValid(values.length), values.length)
    new ColumnBatch(
      Vector(LogicalType.Utf8Dict, LogicalType.Int32),
      Vector(column, ints),
      keys.length,
    )

  private def int32(batch: ColumnBatch): Int32Column =
    batch.columns.lift(1) match
      case Some(column: Int32Column) => column
      case other => fail(s"expected Int32, got $other")

  private def assertStringPairs(actual: Vector[ColumnBatch], expected: Vector[ColumnBatch]): Unit =
    actual.length shouldBe expected.length
    actual.zip(expected).foreach { (left, right) =>
      left.schema shouldBe right.schema
      left.length shouldBe right.length
      val leftKeys = utf8(left)
      val rightKeys = utf8(right)
      leftKeys.dictionary.toSeq shouldBe rightKeys.dictionary.toSeq
      leftKeys.codes.take(left.length).toSeq shouldBe rightKeys.codes.take(right.length).toSeq
      (0 until left.length).map(leftKeys.isValid) shouldBe
        (0 until right.length).map(rightKeys.isValid)
      val leftValues = int32(left)
      val rightValues = int32(right)
      leftValues.values
        .take(left.length)
        .toSeq shouldBe rightValues.values.take(right.length).toSeq
      (0 until left.length).map(leftValues.isValid) shouldBe
        (0 until right.length).map(rightValues.isValid)
    }

  /** Makes the first dictionary entry claim more bytes than the batch still holds. */
  private def stretchDictionary(location: Path): Unit =
    val bytes = Files.readAllBytes(location)
    val header = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)
    header.position(12)
    val columnCount = header.getInt
    header.position(16 + columnCount * 4)
    val batchCount = header.getInt
    require(batchCount == 1, s"truncation test expected one batch, got $batchCount")
    val footerOffset = header.getLong.toInt
    val footerLength = header.getInt
    val footer = ByteBuffer.wrap(bytes, footerOffset, footerLength).order(ByteOrder.LITTLE_ENDIAN)
    val batchOffset = footer.getLong.toInt
    val batchLength = footer.getLong.toInt
    val batch = ByteBuffer.wrap(bytes, batchOffset, batchLength).order(ByteOrder.LITTLE_ENDIAN)
    val wordCount = batch.getInt
    batch.position(batch.position() + wordCount * 8)
    val dictCount = batch.getInt
    require(dictCount > 0, "truncation test expected a dictionary entry")
    // wrap(bytes, offset, length) sets position to the absolute index, so do not add batchOffset.
    val lengthAt = batch.position()
    val claimed = batch.getInt
    putInt(bytes, lengthAt, claimed + 1000000)
    putInt(bytes, footerOffset + 20, checksum(bytes, batchOffset, batchLength))
    putInt(bytes, bytes.length - 4, checksum(bytes, footerOffset, footerLength))
    Files.write(location, bytes)
    ()

  private def putInt(bytes: Array[Byte], at: Int, value: Int): Unit =
    val buffer = ByteBuffer.wrap(bytes, at, 4).order(ByteOrder.LITTLE_ENDIAN)
    buffer.putInt(value)
    ()

  private def checksum(bytes: Array[Byte], offset: Int, length: Int): Int =
    val crc = new CRC32
    crc.update(bytes, offset, length)
    crc.getValue.toInt

  private def fingerprint(
      batch: ColumnBatch,
  ): (Vector[LogicalType], Int, Vector[Vector[(Long, Boolean)]]) =
    val columns = batch.columns.map {
      case column: Int32Column =>
        (0 until batch.length)
          .map(row => (column.values(row).toLong, column.isValid(row)))
          .toVector
      case column: Int64Column =>
        (0 until batch.length).map(row => (column.values(row), column.isValid(row))).toVector
      case other => fail(s"unexpected column ${other.logicalType}")
    }.toVector
    (batch.schema.toVector, batch.length, columns)

  private def assertSame(actual: Vector[ColumnBatch], expected: Vector[ColumnBatch]): Unit =
    actual.map(fingerprint) shouldBe expected.map(fingerprint)

  test("round-trips int columns with validity") {
    withDir { dir =>
      val batches = Vector(intBatch(Seq(1, 2, 3)), nullableIntBatch(Seq(Some(4), None, Some(6))))
      val store = SpillStore.open(dir)
      try
        val file = store.write(batches)
        assertSame(file.read(), batches)
      finally store.close()
    }
  }

  test("round-trips a two-column batch") {
    withDir { dir =>
      val batches = Vector(intPairBatch(Seq(1 -> 10, 2 -> 20)))
      val store = SpillStore.open(dir)
      try assertSame(store.write(batches).read(), batches)
      finally store.close()
    }
  }

  test("round-trips an empty batch and a zero-length batch in the middle") {
    withDir { dir =>
      val empty = intBatch(Seq.empty)
      val batches = Vector(intBatch(Seq(1)), empty, intBatch(Seq(2, 3)))
      val store = SpillStore.open(dir)
      try
        val read = store.write(batches).read()
        read.map(_.length) shouldBe Seq(1, 0, 2)
        assertSame(read, batches)
      finally store.close()
    }
  }

  test("batches yields one batch at a time and agrees with read") {
    withDir { dir =>
      val batches = Vector(
        intBatch(Seq(1, 2, 3)),
        nullableIntBatch(Seq(Some(4), None, Some(6))),
        intBatch(Seq.empty),
        intBatch(Seq(7)),
      )
      val store = SpillStore.open(dir)
      try
        val file = store.write(batches)
        val iterator = file.batches()
        try
          iterator.hasNext shouldBe true
          iterator.hasNext shouldBe true
          val streamed = Vector(iterator.next(), iterator.next(), iterator.next(), iterator.next())
          iterator.hasNext shouldBe false
          assertSame(streamed, batches)
          assertSame(file.read(), batches)
        finally iterator.close()
      finally store.close()
    }
  }

  test("batches throws on a bad checksum before returning that batch") {
    withDir { dir =>
      val batches = Vector(intBatch(Seq(1, 2, 3)), intBatch(Seq(4, 5, 6, 7, 8)))
      val store = SpillStore.open(dir)
      try
        val file = store.write(batches)
        corruptBatch(file.location, batch = 1, count = 2)
        val iterator = file.batches()
        try
          val first = iterator.next()
          assertSame(Vector(first), Vector(Check.first(batches)))
          an[IllegalStateException] should be thrownBy iterator.next()
        finally iterator.close()
      finally store.close()
    }
  }

  test("a corrupted payload fails the checksum") {
    withDir { dir =>
      val store = SpillStore.open(dir)
      try
        val file = store.write(Vector(intBatch(Seq(1, 2, 3))))
        val bytes = Files.readAllBytes(file.location)
        bytes(bytes.length / 2) = (bytes(bytes.length / 2) ^ 0xff).toByte
        Files.write(file.location, bytes)
        an[IllegalStateException] should be thrownBy file.read()
      finally store.close()
    }
  }

  test("a corrupted footer fails the checksum") {
    withDir { dir =>
      val store = SpillStore.open(dir)
      try
        val file = store.write(Vector(intBatch(Seq(1, 2, 3))))
        val bytes = Files.readAllBytes(file.location)
        bytes(bytes.length - 6) = (bytes(bytes.length - 6) ^ 0xff).toByte
        Files.write(file.location, bytes)
        an[IllegalStateException] should be thrownBy file.read()
      finally store.close()
    }
  }

  test("round-trips an unpaired surrogate in a string dictionary") {
    withDir { dir =>
      val lone = "\uD800"
      val batch = stringPair(Seq(Some(lone), Some("a")), Seq(1, 2))
      val store = SpillStore.open(dir)
      try
        val file = store.write(Vector(batch))
        assertStringPairs(file.read(), Vector(batch))
      finally store.close()
    }
  }

  test("round-trips a string key and an int with two dictionaries") {
    withDir { dir =>
      val accent = "é"
      val emoji = "😀"
      val first = stringPair(
        Seq(None, Some(""), Some(accent), Some(emoji)),
        Seq(1, 2, 3, 4),
      )
      val second = stringPair(Seq(Some(emoji), Some("b"), Some("")), Seq(5, 6, 7))
      val batches = Vector(first, second)
      utf8(first).dictionary.toList should not be utf8(second).dictionary.toList
      utf8(first).dictionary.toList shouldBe Seq("", accent, emoji)

      val store = SpillStore.open(dir)
      try
        val file = store.write(batches)
        val raw = Files.readAllBytes(file.location)
        val header = ByteBuffer.wrap(raw).order(ByteOrder.LITTLE_ENDIAN)
        SpillLayout.Version shouldBe 6
        SpillLayout.Utf8Tag shouldBe 3
        header.position(8)
        header.getInt shouldBe SpillLayout.Version
        header.getInt shouldBe 2
        header.getInt shouldBe SpillLayout.Utf8Tag
        header.getInt shouldBe SpillLayout.Int32Tag

        val read = file.read()
        assertStringPairs(read, batches)
        val iterator = file.batches()
        try assertStringPairs(iterator.toVector, batches)
        finally iterator.close()

        corruptBatch(file.location, batch = 1, count = 2)
        an[IllegalStateException] should be thrownBy file.read()
      finally store.close()
    }
  }

  test("a corrupted string-pair footer fails the checksum") {
    withDir { dir =>
      val batch = stringPair(Seq(Some("a"), None), Seq(1, 2))
      val store = SpillStore.open(dir)
      try
        val file = store.write(Vector(batch))
        val bytes = Files.readAllBytes(file.location)
        bytes(bytes.length - 6) = (bytes(bytes.length - 6) ^ 0xff).toByte
        Files.write(file.location, bytes)
        an[IllegalStateException] should be thrownBy file.read()
      finally store.close()
    }
  }

  test("a truncated dictionary fails before it returns rows") {
    withDir { dir =>
      val batch = stringPair(Seq(Some("é"), Some("😀")), Seq(1, 2))
      val store = SpillStore.open(dir)
      try
        val file = store.write(Vector(batch))
        stretchDictionary(file.location)
        val caught = intercept[IllegalArgumentException] {
          val _ = file.read()
        }
        caught.getMessage should include("truncated spill dictionary")
      finally store.close()
    }
  }

  test("round-trips Float64, Float32, and Bool, including a clear bit") {
    withDir { dir =>
      val present = Validity.pack(2, row => row == 0)
      val floats = Float64Column.of(Array(1.5, 0.0), present, 2)
      val narrow = Float32Column.of(Array(1.25f, 0.0f), present, 2)
      val flags = BoolColumn.of(Array(1.toByte, 0.toByte), present, 2)
      val batch = new ColumnBatch(
        Vector(LogicalType.Float64, LogicalType.Float32, LogicalType.Bool),
        Vector(floats, narrow, flags),
        2,
      )
      val store = SpillStore.open(dir)
      try
        val read = store.write(Vector(batch)).read()
        read should have length 1
        val columns = Check.first(read).columns
        columns.length shouldBe 3
        Check.at(columns, 0) match
          case column: Float64Column =>
            column.values(0) shouldBe 1.5
            column.isValid(1) shouldBe false
          case other => fail(s"expected Float64, got ${other.logicalType}")
        Check.at(columns, 1) match
          case column: Float32Column =>
            column.values(0) shouldBe 1.25f
            column.isValid(0) shouldBe true
          case other => fail(s"expected Float32, got ${other.logicalType}")
        Check.at(columns, 2) match
          case column: BoolColumn =>
            column.values(0) shouldBe 1.toByte
            column.isValid(1) shouldBe false
          case other => fail(s"expected Bool, got ${other.logicalType}")
      finally store.close()
    }
  }

  test("a version-2 int file still reads") {
    withDir { dir =>
      val store = SpillStore.open(dir)
      try
        val file = store.write(Vector(intBatch(Seq(1, 2))))
        patchVersion(file.location, 2)
        file.read().map(_.length) shouldBe Vector(2)
      finally store.close()
    }
  }

  test("round-trips a decimal column, including a clear bit") {
    withDir { dir =>
      val present = Validity.pack(2, row => row == 0)
      val column = DecimalColumn.of(4, 2, Array(150L, 0L), present, 2)
      val batch = new ColumnBatch(Vector(LogicalType.Decimal(4, 2)), Vector(column), 2)
      val store = SpillStore.open(dir)
      try
        val read = store.write(Vector(batch)).read()
        read should have length 1
        Check.first(Check.first(read).columns) match
          case values: DecimalColumn =>
            values.precision shouldBe 4
            values.scale shouldBe 2
            values.values(0) shouldBe 150L
            values.isValid(1) shouldBe false
          case other => fail(s"expected a decimal, got ${other.logicalType}")
      finally store.close()
    }
  }

  test("round-trips Date and Timestamp columns, including a clear bit") {
    withDir { dir =>
      val present = Validity.pack(2, row => row == 0)
      val dates = DateColumn.of(Array(19000, 0), present, 2)
      val stamps = TimestampColumn.of(Array(1700000000000000L, 0L), present, 2)
      val batch = new ColumnBatch(
        Vector(LogicalType.Date, LogicalType.Timestamp),
        Vector(dates, stamps),
        2,
      )
      val store = SpillStore.open(dir)
      try
        SpillLayout.DateTag shouldBe 9
        SpillLayout.TimestampTag shouldBe 10
        val read = store.write(Vector(batch)).read()
        read should have length 1
        val columns = Check.first(read).columns
        columns.length shouldBe 2
        Check.at(columns, 0) match
          case column: DateColumn =>
            column.values(0) shouldBe 19000
            column.isValid(1) shouldBe false
          case other => fail(s"expected Date, got ${other.logicalType}")
        Check.at(columns, 1) match
          case column: TimestampColumn =>
            column.values(0) shouldBe 1700000000000000L
            column.isValid(1) shouldBe false
          case other => fail(s"expected Timestamp, got ${other.logicalType}")
      finally store.close()
    }
  }

  test("a version-3 float file still reads") {
    withDir { dir =>
      val store = SpillStore.open(dir)
      try
        val floats = Float64Column.of(Array(1.5, 2.5), Validity.allValid(2), 2)
        val batch = new ColumnBatch(Vector(LogicalType.Float64), Vector(floats), 2)
        val file = store.write(Vector(batch))
        patchVersion(file.location, 3)
        val read = file.read()
        Check.at(Check.first(read).columns, 0) match
          case column: Float64Column => column.values(0) shouldBe 1.5
          case other => fail(s"expected Float64, got ${other.logicalType}")
      finally store.close()
    }
  }

  test("a version-4 decimal file still reads") {
    withDir { dir =>
      val column = DecimalColumn.of(4, 2, Array(150L), Validity.allValid(1), 1)
      val batch = new ColumnBatch(Vector(LogicalType.Decimal(4, 2)), Vector(column), 1)
      val store = SpillStore.open(dir)
      try
        val file = store.write(Vector(batch))
        patchVersion(file.location, 4)
        file.read().map(_.length) shouldBe Vector(1)
      finally store.close()
    }
  }

  test("a version-4 file refuses a date tag") {
    withDir { dir =>
      val column = DateColumn.of(Array(19000), Validity.allValid(1), 1)
      val batch = new ColumnBatch(Vector(LogicalType.Date), Vector(column), 1)
      val store = SpillStore.open(dir)
      try
        val file = store.write(Vector(batch))
        patchVersion(file.location, 4)
        val refused = intercept[IllegalArgumentException] {
          val _ = file.read()
        }
        refused.getMessage should include("unknown spill column tag")
      finally store.close()
    }
  }

  test("a version-4 file refuses a timestamp tag") {
    withDir { dir =>
      val column = TimestampColumn.of(Array(1700000000000000L), Validity.allValid(1), 1)
      val batch = new ColumnBatch(Vector(LogicalType.Timestamp), Vector(column), 1)
      val store = SpillStore.open(dir)
      try
        val file = store.write(Vector(batch))
        patchVersion(file.location, 4)
        val refused = intercept[IllegalArgumentException] {
          val _ = file.read()
        }
        refused.getMessage should include("unknown spill column tag")
      finally store.close()
    }
  }

  test("round-trips a Time column, including a clear bit") {
    withDir { dir =>
      val present = Validity.pack(2, row => row == 0)
      val times = TimeColumn.of(Array(3_723_500_000L, 0L), present, 2)
      val batch = new ColumnBatch(Vector(LogicalType.Time), Vector(times), 2)
      val store = SpillStore.open(dir)
      try
        SpillLayout.Version shouldBe 6
        SpillLayout.TimeTag shouldBe 11
        SpillLayout.BinaryTag shouldBe 12
        SpillLayout.UuidTag shouldBe 13
        val read = store.write(Vector(batch)).read()
        read should have length 1
        val columns = Check.first(read).columns
        columns.length shouldBe 1
        Check.at(columns, 0) match
          case column: TimeColumn =>
            column.values(0) shouldBe 3_723_500_000L
            column.isValid(0) shouldBe true
            column.isValid(1) shouldBe false
          case other => fail(s"expected Time, got ${other.logicalType}")
      finally store.close()
    }
  }

  test("a version-4 file refuses a time tag") {
    withDir { dir =>
      val column = TimeColumn.of(Array(3_723_500_000L), Validity.allValid(1), 1)
      val batch = new ColumnBatch(Vector(LogicalType.Time), Vector(column), 1)
      val store = SpillStore.open(dir)
      try
        val file = store.write(Vector(batch))
        patchVersion(file.location, 4)
        val refused = intercept[IllegalArgumentException] {
          val _ = file.read()
        }
        refused.getMessage should include("unknown spill column tag")
      finally store.close()
    }
  }

  test("round-trips Binary and Uuid columns, including nulls and empty bytes") {
    withDir { dir =>
      val present = Validity.pack(4, row => row != 2)
      val binary =
        BinaryColumn.of(Array(0, 2, 2, 2, 5), Array[Byte](1, 2, 3, 4, 5), present, 4)
      val uuid = UuidColumn.of(
        Array(1L, 2L, 0L, -1L),
        Array(3L, 4L, 0L, Long.MinValue),
        present,
        4,
      )
      val batch = new ColumnBatch(
        Vector(LogicalType.Binary, LogicalType.Uuid),
        Vector(binary, uuid),
        4,
      )
      val store = SpillStore.open(dir)
      try
        SpillLayout.Version shouldBe 6
        SpillLayout.BinaryTag shouldBe 12
        SpillLayout.UuidTag shouldBe 13
        SpillLayout.logicalType(SpillLayout.BinaryTag, 6) shouldBe LogicalType.Binary
        SpillLayout.logicalType(SpillLayout.UuidTag, 6) shouldBe LogicalType.Uuid
        SpillLayout.accepts(5) shouldBe true
        val read = store.write(Vector(batch)).read()
        read should have length 1
        val columns = Check.first(read).columns
        columns.length shouldBe 2
        Check.at(columns, 0) match
          case column: BinaryColumn =>
            column.length shouldBe 4
            column.isValid(0) shouldBe true
            column.value(0).toSeq shouldBe Seq[Byte](1, 2)
            column.isValid(1) shouldBe true
            column.value(1).toSeq shouldBe Seq.empty[Byte]
            column.isValid(2) shouldBe false
            column.value(3).toSeq shouldBe Seq[Byte](3, 4, 5)
          case other => fail(s"expected Binary, got ${other.logicalType}")
        Check.at(columns, 1) match
          case column: UuidColumn =>
            column.msbs.toSeq shouldBe Seq(1L, 2L, 0L, -1L)
            column.lssbs.toSeq shouldBe Seq(3L, 4L, 0L, Long.MinValue)
            column.isValid(0) shouldBe true
            column.isValid(2) shouldBe false
          case other => fail(s"expected Uuid, got ${other.logicalType}")
      finally store.close()
    }
  }

  test("a version-5 file refuses binary and uuid tags") {
    withDir { dir =>
      val present = Validity.allValid(1)
      val batch = new ColumnBatch(
        Vector(LogicalType.Binary, LogicalType.Uuid),
        Vector(
          BinaryColumn.of(Array(0, 1), Array[Byte](7), present, 1),
          UuidColumn.of(Array(1L), Array(2L), present, 1),
        ),
        1,
      )
      val store = SpillStore.open(dir)
      try
        val file = store.write(Vector(batch))
        patchVersion(file.location, 5)
        val refused = intercept[IllegalArgumentException] {
          val _ = file.read()
        }
        refused.getMessage should include("unknown spill column tag")
      finally store.close()
    }
  }

  test("a version-5 int file still reads") {
    withDir { dir =>
      val store = SpillStore.open(dir)
      try
        val file = store.write(Vector(intBatch(Seq(1, 2))))
        patchVersion(file.location, 5)
        val read = file.read()
        read should have length 1
        Check.at(Check.first(read).columns, 0) match
          case column: Int32Column => column.values.toSeq shouldBe Seq(1, 2)
          case other => fail(s"expected Int32, got ${other.logicalType}")
      finally store.close()
    }
  }

  test("a version-3 file refuses a decimal tag") {
    withDir { dir =>
      val column = DecimalColumn.of(4, 2, Array(150L), Validity.allValid(1), 1)
      val batch = new ColumnBatch(Vector(LogicalType.Decimal(4, 2)), Vector(column), 1)
      val store = SpillStore.open(dir)
      try
        val file = store.write(Vector(batch))
        patchVersion(file.location, 3)
        val refused = intercept[IllegalArgumentException] {
          val _ = file.read()
        }
        refused.getMessage should include("unknown spill column tag")
      finally store.close()
    }
  }

  test("a version-2 file refuses a float tag") {
    withDir { dir =>
      val floats = Float64Column.of(Array(1.0), Validity.allValid(1), 1)
      val batch = new ColumnBatch(Vector(LogicalType.Float64), Vector(floats), 1)
      val store = SpillStore.open(dir)
      try
        val file = store.write(Vector(batch))
        patchVersion(file.location, 2)
        val refused = intercept[IllegalArgumentException] {
          val _ = file.read()
        }
        refused.getMessage should include("unknown spill column tag")
      finally store.close()
    }
  }

  test("deletes its files after success and after a failure") {
    withDir { dir =>
      val store = SpillStore.open(dir)
      store.write(Vector(intBatch(Seq(1))))
      store.close()
      SpillStore.listForTest(dir) shouldBe empty

      an[IllegalStateException] should be thrownBy
        SpillStore.withSpill(dir, maxFiles = 100, maxBytes = 8L) { spill =>
          spill.write(Vector(intBatch(Seq(1, 2, 3, 4))))
        }
      SpillStore.listForTest(dir) shouldBe empty
    }
  }

  test("enforces the file cap at the boundary") {
    withDir { dir =>
      val store = SpillStore.open(dir, maxFiles = 3, maxBytes = 1L << 20)
      try
        store.write(Vector(intBatch(Seq(1))))
        store.write(Vector(intBatch(Seq(2))))
        an[IllegalStateException] should be thrownBy store.write(Vector(intBatch(Seq(3))))
      finally store.close()
    }
  }

  test("enforces the byte cap at the boundary") {
    withDir { dir =>
      val batch = intBatch((0 until 100))
      val store = SpillStore.open(dir, maxFiles = 100, maxBytes = 64L)
      try an[IllegalStateException] should be thrownBy store.write(Vector(batch))
      finally store.close()
      SpillStore.listForTest(dir) shouldBe empty
    }
  }

  test("the byte cap is exclusive at the exact file size") {
    withDir { dir =>
      val batch = intBatch((0 until 100))
      val probe = SpillStore.open(dir, maxFiles = 100, maxBytes = 1L << 20)
      val size =
        try Files.size(probe.write(Vector(batch)).location)
        finally probe.close()
      SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))

      val fits = SpillStore.open(dir, maxFiles = 100, maxBytes = size + 1L)
      try Check.isNull(fits.write(Vector(batch))) shouldBe false
      finally fits.close()

      val exact = SpillStore.open(dir, maxFiles = 100, maxBytes = size)
      try an[IllegalStateException] should be thrownBy exact.write(Vector(batch))
      finally exact.close()
    }
  }

  test("sweeps dead pid files and keeps live ones") {
    withDir { dir =>
      val live = dir.resolve(s"live.${ProcessHandle.current().pid}.spill")
      val dead = dir.resolve("dead.999999999.spill")
      val liveTemp = dir.resolve(s"busy.${ProcessHandle.current().pid}.tmp")
      val deadTemp = dir.resolve("stale.999999999.tmp")
      Seq(live, dead, liveTemp, deadTemp).foreach(path => Files.write(path, Array[Byte](1, 2, 3)))

      val store = SpillStore.open(dir)
      try
        Files.exists(live) shouldBe true
        Files.exists(liveTemp) shouldBe true
        Files.exists(dead) shouldBe false
        Files.exists(deadTemp) shouldBe false
      finally
        store.close()
        Seq(live, liveTemp).foreach(path => Files.deleteIfExists(path))
    }
  }

  test("a second close is a no-op") {
    withDir { dir =>
      val store = SpillStore.open(dir)
      store.write(Vector(intBatch(Seq(1))))
      store.close()
      store.close()
      SpillStore.listForTest(dir) shouldBe empty
    }
  }

  test("a closed store refuses a write") {
    withDir { dir =>
      val store = SpillStore.open(dir)
      store.close()
      an[IllegalStateException] should be thrownBy store.write(Vector(intBatch(Seq(1))))
    }
  }
