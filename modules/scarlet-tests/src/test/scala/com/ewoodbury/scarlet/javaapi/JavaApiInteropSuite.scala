package com.ewoodbury.scarlet.javaapi

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{BinaryBytes, ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Runs the real Java interop tests of [[JavaApiInteropTest]] — plain Java, only `java.*` types
 * plus the facade — as part of `sbt test`. The Java file holds the assertions; this suite only
 * invokes each method so a mismatch fails the build.
 */
class JavaApiInteropSuite extends AnyFunSuite with Matchers:

  test("builds a table from primitive arrays and runs engine actions") {
    JavaApiInteropTest.buildTableFromArrays()
  }

  test("runs SQL filter, group, and a scalar count(*) through the facade") {
    JavaApiInteropTest.sqlFilterAndGroup()
  }

  test("reads columnar batches through a cursor, nulls included") {
    JavaApiInteropTest.cursorReadsBatches()
  }

  test("applies timeout, memory-limit, and cancellation options") {
    JavaApiInteropTest.timeoutAndCancellationOptions()
  }

  test("closes the engine idempotently and keeps a borrowed pool running") {
    JavaApiInteropTest.engineCloseSemantics()
  }

  test("builds engine options from Java and runs engines with 1 and 2 threads") {
    JavaApiInteropTest.engineOptions()
  }

  test("prepares SQL once and binds later parameters from Java") {
    JavaApiInteropTest.preparedSqlBindsWithoutReparsing()
  }

  test("refuses an empty table builder as a user failure") {
    JavaApiInteropTest.emptyBuilderRefusesAsUserFailure()
  }

  test("exposes a time column as Long micros in cursor batches and rows") {
    ExecutionModuleSupport.initialize()
    val fields = Vector(
      ColumnField("id", ColumnKind.Int32),
      ColumnField("t", ColumnKind.Time),
    )
    val table = new Table(
      DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2)),
          WideInput.nullableTimes(
            "t",
            Array(3_723_500_000L, 0L),
            Array(true, false),
          ),
        ),
        1,
      ),
      fields,
    )
    val engine = ScarletEngine.create()
    try
      val rows = engine.collect(table)
      rows.length shouldBe 2
      rows(0).values().toVector shouldBe Vector(
        Integer.valueOf(1),
        java.lang.Long.valueOf(3_723_500_000L),
      )
      rows(1).values()(0) shouldBe Integer.valueOf(2)
      Option(rows(1).values()(1)).isEmpty shouldBe true
      val cursor = engine.openCursor(table)
      try
        val batch = cursor.next()
        val column = batch.column("t")
        column.kind() shouldBe "Time"
        column.name() shouldBe "t"
        column.present().toVector shouldBe Vector(true, false)
      finally cursor.close()
    finally engine.close()
  }

  test("exposes binary bytes and uuid values in rows and cursor kinds") {
    ExecutionModuleSupport.initialize()
    val bytes = BinaryBytes(Array[Byte](1, 2, 3))
    val uuid = java.util.UUID.fromString("123e4567-e89b-12d3-a456-426614174000")
    val fields = Vector(
      ColumnField("id", ColumnKind.Int32),
      ColumnField("b", ColumnKind.Binary),
      ColumnField("u", ColumnKind.Uuid),
    )
    val table = new Table(
      DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2)),
          WideInput.nullableBinaries("b", Array(bytes, BinaryBytes.empty), Array(true, false)),
          WideInput.nullableUuids(
            "u",
            Array(uuid.getMostSignificantBits, 0L),
            Array(uuid.getLeastSignificantBits, 0L),
            Array(true, false),
          ),
        ),
        1,
      ),
      fields,
    )
    val engine = ScarletEngine.create()
    try
      val rows = engine.collect(table)
      rows.length shouldBe 2
      java.util.Arrays.deepToString(rows(0).values()) shouldBe
        "[1, [1, 2, 3], 123e4567-e89b-12d3-a456-426614174000]"
      rows(0).values()(2) shouldBe uuid
      java.util.Arrays.deepToString(rows(1).values()) shouldBe "[2, null, null]"
      val cursor = engine.openCursor(table)
      try
        val batch = cursor.next()
        batch.column("b").kind() shouldBe "Binary"
        batch.column("u").kind() shouldBe "Uuid"
        batch.column("b").present().toVector shouldBe Vector(true, false)
        batch.column("u").present().toVector shouldBe Vector(true, false)
      finally cursor.close()
    finally engine.close()
  }

  test("batch rows read every kind and null without materializing cells") {
    ExecutionModuleSupport.initialize()
    val uuid = java.util.UUID.fromString("123e4567-e89b-12d3-a456-426614174000")
    val present = Array(true, false, true)
    val fields = Vector(
      ColumnField("i", ColumnKind.Int32),
      ColumnField("l", ColumnKind.Int64),
      ColumnField("d", ColumnKind.Float64),
      ColumnField("f", ColumnKind.Float32),
      ColumnField("b", ColumnKind.Bool),
      ColumnField("s", ColumnKind.Utf8),
      ColumnField("dec", ColumnKind.Decimal(10, 2)),
      ColumnField("dt", ColumnKind.Date),
      ColumnField("ts", ColumnKind.Timestamp),
      ColumnField("t", ColumnKind.Time),
      ColumnField("bin", ColumnKind.Binary),
      ColumnField("u", ColumnKind.Uuid),
    )
    val table = new Table(
      DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("i", Array(7, 0, -3), present),
          WideInput.nullableLongs("l", Array(9_000_000_000L, 0L, -5L), present),
          WideInput.nullableDoubles("d", Array(1.5, 0.0, Double.NaN), present),
          WideInput.nullableFloats("f", Array(2.5f, 0f, -1.25f), present),
          WideInput.nullableBools("b", Array(true, false, false), present),
          WideInput.nullableStrings("s", Array("red", "", "blue"), present),
          WideInput.nullableDecimals("dec", 10, 2, Array(12345L, 0L, -99L), present),
          WideInput.nullableDates("dt", Array(19723, 0, 0), present),
          WideInput.nullableTimestamps("ts", Array(86_400_000_000L, 0L, -1L), present),
          WideInput.nullableTimes("t", Array(3_723_500_000L, 0L, 0L), present),
          WideInput.nullableBinaries(
            "bin",
            Array(BinaryBytes(Array[Byte](1, 2)), BinaryBytes.empty, BinaryBytes(Array[Byte](3))),
            present,
          ),
          WideInput.nullableUuids(
            "u",
            Array(uuid.getMostSignificantBits, 0L, uuid.getMostSignificantBits),
            Array(uuid.getLeastSignificantBits, 0L, uuid.getLeastSignificantBits),
            present,
          ),
        ),
        1,
      ),
      fields,
    )
    val engine = ScarletEngine.create()
    try
      val collected = engine.collect(table)
      val cursor = engine.openCursor(table)
      try
        val batch = cursor.next()
        (0 until 3).foreach { index =>
          java.util.Arrays.deepToString(batch.row(index).values()) shouldBe
            java.util.Arrays.deepToString(collected(index).values())
          batch.row(index).columnCount() shouldBe 12
        }
        val first = batch.row(0)
        first.isNull(0) shouldBe false
        first.decimal(6) shouldBe java.math.BigDecimal.valueOf(12345L, 2)
        first.localDate(7) shouldBe java.time.LocalDate.ofEpochDay(19723L)
        first.localDateTime(8) shouldBe java.time.LocalDateTime.of(1970, 1, 2, 0, 0)
        first.instant(8) shouldBe java.time.Instant.parse("1970-01-02T00:00:00Z")
        first.localTime(9) shouldBe java.time.LocalTime.ofNanoOfDay(3_723_500_000_000L)
        first.uuid(11) shouldBe uuid
        first.bytes(10).toVector shouldBe Vector[Byte](1, 2)
        val nullRow = batch.row(1)
        (0 until 12).foreach { ordinal => nullRow.isNull(ordinal) shouldBe true }
        Option(nullRow.decimal(6)).isEmpty shouldBe true
        Option(nullRow.localDate(7)).isEmpty shouldBe true
        Option(nullRow.localDateTime(8)).isEmpty shouldBe true
        Option(nullRow.instant(8)).isEmpty shouldBe true
        Option(nullRow.localTime(9)).isEmpty shouldBe true
        Option(nullRow.uuid(11)).isEmpty shouldBe true
        Option(nullRow.bytes(10)).isEmpty shouldBe true
        batch.row(2).values()(2) match
          case number: java.lang.Double =>
            java.lang.Double.isNaN(number.doubleValue()) shouldBe true
          case other => fail(s"expected a Double, found $other")
        intercept[IllegalArgumentException] { batch.row(3) }
        intercept[IllegalArgumentException] { batch.row(-1) }
        intercept[IllegalArgumentException] { first.decimal(0) }
        intercept[IllegalArgumentException] { first.isNull(99) }
        intercept[IllegalArgumentException] { first.localDate(99) }
      finally cursor.close()
    finally engine.close()
  }
