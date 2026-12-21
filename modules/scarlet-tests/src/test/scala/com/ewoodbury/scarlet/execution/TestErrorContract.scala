package com.ewoodbury.scarlet.execution

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.Sql

/** Explicit failure traits: the throw site chooses, and the message text does not. */
class TestErrorContract extends AnyFunSuite with Matchers:

  private def sales: Dataset[Row] =
    Dataset.fromColumns(Vector(Column.int32("id", Array(1, 2))), 1)

  test("recursive UNION distinct is unsupported even though the message omits not supported") {
    val thrown = intercept[IllegalArgumentException] {
      val _ = Sql.run(
        "with recursive t as (select id from sales union select id from sales) select id from t",
        Map("sales" -> sales),
      )
    }
    thrown shouldBe a[ScarletUnsupportedException]
    thrown shouldBe a[ScarletUnsupportedFailure]
    thrown.getMessage shouldBe "a recursive with must be union all"
    thrown.getMessage.contains("not supported") shouldBe false
  }

  test("a short packed row is a user failure and still an IllegalArgumentException") {
    val fields = Vector(
      ColumnField("a", ColumnKind.Int32),
      ColumnField("b", ColumnKind.Int32),
    )
    val row = Row(Vector(ColumnField("a", ColumnKind.Int32)), Vector(Cell.Int32(1)))
    val thrown = intercept[IllegalArgumentException] {
      val _ = WidePack.toColumns(Vector(row), fields)
    }
    thrown shouldBe a[ScarletUserException]
    thrown shouldBe a[ScarletUserFailure]
    thrown should not be a[ScarletUnsupportedException]
    thrown.getMessage shouldBe "column 1 outside width 1"
  }

  test("a scan batch with a different column name is a user failure") {
    val source = new TableSource:
      val schema: Vector[ColumnField] = Vector(ColumnField("id", ColumnKind.Int32))
      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val _ = projection
        val _ = limit
        ColumnarCursor.of(Vector(ColumnarBatch.ofInt32("other", Array(1))))
    val thrown = intercept[IllegalArgumentException] {
      val _ = Dataset.fromSource(source).collect()
    }
    thrown shouldBe a[ScarletUserException]
    thrown shouldBe a[ScarletUserFailure]
    thrown.getMessage shouldBe "scan returned columns other, expected id"
  }
