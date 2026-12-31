package com.ewoodbury.scarlet.javaapi

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, ScarletUserFailure}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
  * Assignment 1325: user-facing checks in the Java cursor and column-schema builders raise
  * `ScarletUserFailure` with the messages unchanged (including the `requirement failed: ` prefix
  * the former `require` calls produced). Every case goes through a public entry point and asserts
  * the exact class with `getClass`, not just the `IllegalArgumentException` superclass.
  */
class TestJavaCursorColumnsErrors1325 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private def table(): Table =
    new Table(
      DatasetPlans.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2)), WideInput.strings("name", Array("ada", "bob"))),
        1,
      ),
      Vector(ColumnField("id", ColumnKind.Int32), ColumnField("name", ColumnKind.Utf8)),
    )

  private def firstBatch(): Batch =
    val engine = ScarletEngine.create()
    val cursor = engine.openCursor(table())
    cursor.next()

  "Cursor" should "refuse an ordinal outside the width as a user failure" in {
    val batch = firstBatch()
    val thrown = the[IllegalArgumentException] thrownBy batch.column(2)
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage shouldBe "column 2 outside width 2"
    val negative = the[IllegalArgumentException] thrownBy batch.column(-1)
    negative.getClass shouldBe classOf[ScarletUserFailure]
    negative.getMessage shouldBe "column -1 outside width 2"
  }

  it should "refuse an unknown column name as a user failure" in {
    val batch = firstBatch()
    val thrown = the[IllegalArgumentException] thrownBy batch.column("missing")
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage shouldBe "batch has no column named missing"
  }

  "Columns" should "refuse an empty schema as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy Columns.builder().build()
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage shouldBe "requirement failed: a schema needs at least one column"
  }

  it should "refuse an empty column name as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy Columns.builder().int32("")
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage shouldBe "requirement failed: a column name must not be empty"
  }

  it should "refuse a repeated column name as a user failure" in {
    val thrown = the[IllegalArgumentException] thrownBy Columns.builder().int32("id").utf8("id")
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown.getMessage shouldBe "column id is repeated"
  }
