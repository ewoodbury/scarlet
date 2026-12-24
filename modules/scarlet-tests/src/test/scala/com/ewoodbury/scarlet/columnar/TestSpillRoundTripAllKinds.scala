package com.ewoodbury.scarlet.columnar
import java.nio.file.{Files, Path}
import java.nio.{ByteBuffer, ByteOrder}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Spill store round-trip and refusal coverage across every column kind: boundary values, nulls in
 * every position, awkward strings, batch and empty-batch ordering, current and older versions,
 * truncated/corrupt/unknown-version refusals, and cleanup.
 */
class TestSpillRoundTripAllKinds extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val allKindsSchema = Vector(
    LogicalType.Int32,
    LogicalType.Int64,
    LogicalType.Float64,
    LogicalType.Float32,
    LogicalType.Bool,
    LogicalType.Utf8Dict,
    LogicalType.Decimal(1, 0),
    LogicalType.Decimal(9, 2),
    LogicalType.Decimal(18, 4),
    LogicalType.Date,
    LogicalType.Timestamp,
    LogicalType.Time,
    LogicalType.Binary,
    LogicalType.Uuid,
  )

  private val boundaryBatch =
    val valid = Validity.allValid(4)
    new ColumnBatch(
      allKindsSchema,
      Vector(
        Int32Column.of(Array(Int.MinValue, Int.MaxValue, 0, 1), valid, 4),
        Int64Column.of(Array(Long.MinValue, Long.MaxValue, 0L, 1L), valid, 4),
        Float64Column.of(
          Array(-0.0, Double.MaxValue, Double.MinPositiveValue, Double.NaN),
          valid,
          4,
        ),
        Float32Column.of(
          Array(Float.MinPositiveValue, -0.0f, Float.MaxValue, Float.NaN),
          valid,
          4,
        ),
        BoolColumn.of(Array(1.toByte, 0.toByte, 1.toByte, 0.toByte), valid, 4),
        DictUtf8Column.fromNullable(
          Vector(Some("plain"), Some("héllo \uD83D\uDE00"), Some("x"), Some("")),
        ),
        DecimalColumn.of(1, 0, Array(-9L, 9L, 0L, 1L), valid, 4),
        DecimalColumn.of(9, 2, Array(-999_999_999L, 999_999_999L, 0L, 1L), valid, 4),
        DecimalColumn.of(
          18,
          4,
          Array(-999_999_999_999_999_999L, 999_999_999_999_999_999L, 0L, 1L),
          valid,
          4,
        ),
        DateColumn.of(Array(-1, -25442, 0, 19789), valid, 4),
        TimestampColumn.of(Array(-500_000L, -1L, 0L, 1709807400_000000L), valid, 4),
        TimeColumn.of(Array(0L, 86_399_999_999L, 3_723_500_000L, 86_399_999_999L), valid, 4),
        BinaryColumn.of(
          Array(0, 0, 4, 5, 7),
          Array[Byte](-1, 0, 127, -128, 0, 127, -128),
          valid,
          4,
        ),
        UuidColumn.of(
          Array(Long.MinValue, Long.MaxValue, 0L, 1L),
          Array(Long.MinValue, Long.MaxValue, 0L, -1L),
          valid,
          4,
        ),
      ),
      4,
    )

  "the spill store" should "round-trip boundary values for every column kind" in {
    withDir { dir =>
      val store = SpillStore.open(dir)
      try
        val file = store.write(Vector(boundaryBatch))
        SpillLayout.Version shouldBe 6
        assertSame(file.read(), Vector(boundaryBatch))
        val iterator = file.batches()
        try assertSame(iterator.toVector, Vector(boundaryBatch))
        finally iterator.close()
      finally store.close()
    }
  }

  "nulls" should "stay null in every kind, position, and all-null column" in {
    val present = Array(false, true, false)
    val valid = Validity.pack(3, row => present(row))
    val allNull = Validity.pack(3, _ => false)
    val nullSchema = allKindsSchema :+ LogicalType.Int32
    val nullBatch = new ColumnBatch(
      nullSchema,
      Vector(
        Int32Column.of(Array(0, 42, 0), valid, 3),
        Int64Column.of(Array(0L, 43L, 0L), valid, 3),
        Float64Column.of(Array(0.0, 1.5, 0.0), valid, 3),
        Float32Column.of(Array(0.0f, 0.5f, 0.0f), valid, 3),
        BoolColumn.of(Array(0.toByte, 1.toByte, 0.toByte), valid, 3),
        DictUtf8Column.fromNullable(Vector(None, Some("present"), None)),
        DecimalColumn.of(1, 0, Array(0L, 7L, 0L), valid, 3),
        DecimalColumn.of(9, 2, Array(0L, 1234L, 0L), valid, 3),
        DecimalColumn.of(18, 4, Array(0L, 123456789L, 0L), valid, 3),
        DateColumn.of(Array(0, 1, 0), valid, 3),
        TimestampColumn.of(Array(0L, 1_000_000L, 0L), valid, 3),
        TimeColumn.of(Array(0L, 3_723_000_000L, 0L), valid, 3),
        BinaryColumn.of(Array(0, 0, 3, 3), Array[Byte](1, 2, 3), valid, 3),
        UuidColumn.of(Array(0L, 5L, 0L), Array(0L, 6L, 0L), valid, 3),
        Int32Column.of(Array(0, 0, 0), allNull, 3),
      ),
      3,
    )
    withDir { dir =>
      val store = SpillStore.open(dir)
      try
        val read = store.write(Vector(nullBatch)).read()
        read.length shouldBe 1
        val first = read.headOption.getOrElse(fail("expected one batch"))
        first.length shouldBe 3
        first.columns.length shouldBe nullSchema.length
        (0 until first.length).foreach { row =>
          val expectedPresent = row == 1
          first.columns.zipWithIndex.foreach { (column, index) =>
            val expected = if index == 14 then false else expectedPresent
            column.isValid(row) shouldBe expected
          }
        }
        assertSame(read, Vector(nullBatch))
      finally store.close()
    }
  }

  private val longText = Vector.fill(2048)("long").mkString("-")

  "awkward strings" should "round-trip empty, null, Unicode, quotes, CR/LF, and long text" in {
    val batch = new ColumnBatch(
      Vector(LogicalType.Utf8Dict),
      Vector(
        DictUtf8Column.fromNullable(
          Vector(
            Some(""),
            None,
            Some("héllo \uD83D\uDE00"),
            Some("quote \"inside\""),
            Some("line\nbreak\rcr"),
            Some(longText),
          ),
        ),
      ),
      6,
    )
    withDir { dir =>
      val store = SpillStore.open(dir)
      try assertSame(store.write(Vector(batch)).read(), Vector(batch))
      finally store.close()
    }
  }

  "batch shapes" should "preserve empty batches and batch order" in {
    val first = intBatch(Array(1, 2, 3))
    val emptyBatch = intBatch(Array.empty)
    val second = intBatch(Array(4, 5))
    val batches = Vector(first, emptyBatch, second)
    withDir { dir =>
      val store = SpillStore.open(dir)
      try
        val file = store.write(batches)
        val read = file.read()
        read.map(_.length) shouldBe Seq(3, 0, 2)
        assertSame(read, batches)
        val iterator = file.batches()
        try
          val streamed = iterator.toVector
          streamed.map(_.length) shouldBe Seq(3, 0, 2)
          assertSame(streamed, batches)
        finally iterator.close()
        val onlyEmpty = store.write(Vector(emptyBatch)).read()
        onlyEmpty.map(_.length) shouldBe Seq(0)
        assertSame(onlyEmpty, Vector(emptyBatch))
      finally store.close()
      SpillStore.listForTest(dir) shouldBe empty
    }
  }

  "versions and refusals" should "read older supported versions and refuse bad files" in {
    withDir { dir =>
      val store = SpillStore.open(dir)
      try
        val file = store.write(Vector(intBatch(Array(1, 2, 3))))
        val bytes = Files.readAllBytes(file.location)
        val header = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)
        header.position(8)
        header.getInt shouldBe 6
        SpillLayout.Version shouldBe 6

        Vector(2, 3, 4, 5).foreach { version =>
          patchVersion(file.location, version)
          assertSame(file.read(), Vector(intBatch(Array(1, 2, 3))))
        }

        patchVersion(file.location, 7)
        val unknown = intercept[IllegalArgumentException] {
          val _ = file.read()
        }
        unknown.getMessage should include("version 7")
        unknown.getMessage should include("not supported")

        val truncatedPath = dir.resolve("truncated.spill")
        val _ = Files.write(truncatedPath, bytes.take(8))
        val truncated = intercept[IllegalArgumentException] {
          val _ = SpillCodec.read(truncatedPath)
        }
        truncated.getMessage should include("truncated spill file")

        val corruptPath = dir.resolve("corrupt.spill")
        val corrupt = bytes.clone()
        corrupt(corrupt.length / 2) = (corrupt(corrupt.length / 2) ^ 0xff).toByte
        val _ = Files.write(corruptPath, corrupt)
        val corruptFailure = intercept[RuntimeException] {
          val _ = SpillCodec.read(corruptPath)
        }
        corruptFailure.getMessage should include("CRC32")
      finally store.close()
    }
  }

  private def intBatch(values: Array[Int]): ColumnBatch =
    val column = Int32Column.of(values, Validity.allValid(values.length), values.length)
    new ColumnBatch(Vector(LogicalType.Int32), Vector(column), values.length)

  private def patchVersion(location: Path, version: Int): Unit =
    val bytes = Files.readAllBytes(location)
    val header = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)
    header.position(8)
    header.putInt(version)
    val _ = Files.write(location, bytes)

  private def fingerprint(
      batch: ColumnBatch,
  ): (Vector[LogicalType], Int, Vector[Vector[(String, Boolean)]]) =
    val columns = batch.columns
      .zip(batch.schema)
      .map { (column, logical) =>
        (0 until batch.length).map { row =>
          val present = column.isValid(row)
          val value = if present then valueOf(column, logical, row) else ""
          (value, present)
        }.toVector
      }
      .toVector
    (batch.schema.toVector, batch.length, columns)

  private def valueOf(column: Column, logical: LogicalType, row: Int): String =
    (column, logical) match
      case (c: Int32Column, _) => c.values(row).toString
      case (c: Int64Column, _) => c.values(row).toString
      case (c: Float64Column, _) =>
        java.lang.Long.toHexString(java.lang.Double.doubleToRawLongBits(c.values(row)))
      case (c: Float32Column, _) =>
        Integer.toHexString(java.lang.Float.floatToRawIntBits(c.values(row)))
      case (c: BoolColumn, _) => c.values(row).toString
      case (c: DictUtf8Column, _) => c.dictionary(c.codes(row))
      case (c: DecimalColumn, LogicalType.Decimal(p, s)) => s"$p,$s,${c.values(row)}"
      case (c: DateColumn, _) => c.values(row).toString
      case (c: TimestampColumn, _) => c.values(row).toString
      case (c: TimeColumn, _) => c.values(row).toString
      case (c: BinaryColumn, _) =>
        c.value(row).map(byte => (byte & 0xff).toString).mkString(",")
      case (c: UuidColumn, _) => s"${c.msbs(row)},${c.lssbs(row)}"
      case (other, _) => fail(s"unexpected column ${other.logicalType}")

  private def assertSame(actual: Vector[ColumnBatch], expected: Vector[ColumnBatch]): Unit =
    actual.map(fingerprint) shouldBe expected.map(fingerprint)

  private def withDir(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-spill-allkinds")
    try body(dir)
    finally
      val stream = Files.walk(dir)
      try
        stream
          .sorted(java.util.Comparator.reverseOrder())
          .forEach(path => { val _ = Files.deleteIfExists(path) })
      finally stream.close()

end TestSpillRoundTripAllKinds
