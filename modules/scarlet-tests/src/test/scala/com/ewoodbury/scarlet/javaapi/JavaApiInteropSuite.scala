package com.ewoodbury.scarlet.javaapi

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{BinaryBytes, ColumnField, ColumnKind, WideInput}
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

  test("prepares SQL once and binds later parameters from Java") {
    JavaApiInteropTest.preparedSqlBindsWithoutReparsing()
  }

  test("exposes a time column as Long micros in cursor batches and rows") {
    ExecutionModuleSupport.initialize()
    val fields = Vector(
      ColumnField("id", ColumnKind.Int32),
      ColumnField("t", ColumnKind.Time),
    )
    val table = new Table(
      Dataset.ofColumns(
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
      Dataset.ofColumns(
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
