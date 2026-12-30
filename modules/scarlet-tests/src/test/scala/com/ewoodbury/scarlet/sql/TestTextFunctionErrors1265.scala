package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.columnar.internal.{
  BinaryColumn,
  DictUtf8Column,
  Int32Column,
  Validity,
  WideText,
}
import com.ewoodbury.scarlet.core.{BinaryBytes, ScarletUnsupportedFailure}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * `WideText` unsupported-kind throws are typed. The SQL binder refuses these kinds first (via
 * `ColumnExpr.checked`), so the `WideText` sites are exercised directly here; the SQL specs pin
 * that the binder refusal is unchanged.
 */
class TestTextFunctionErrors1265 extends AnyFlatSpec with Matchers:

  ExecutionModuleSupport.initialize()

  private val ints: Int32Column = Int32Column.of(Array(1, 2), Validity.allValid(2), 2)
  private val binary: BinaryColumn =
    BinaryColumn.of(
      Array(0, 1, 3),
      "xyz".getBytes(java.nio.charset.StandardCharsets.UTF_8),
      Validity.allValid(2),
      2,
    )
  private val texts: DictUtf8Column = DictUtf8Column.fromNullable(Seq(Some("ab"), Some("cde")))

  private def typed(thunk: => Any): Throwable =
    try
      thunk
      fail("expected a typed unsupported failure")
    catch case e: IllegalArgumentException => e

  "WideText.length over an int column" should "raise a typed unsupported failure" in {
    val e = typed(WideText.length(ints, 2))
    e.getClass shouldBe classOf[ScarletUnsupportedFailure]
    e.getMessage shouldBe "length of Int32 is not supported"
  }

  "WideText.length over a binary column" should "raise a typed unsupported failure" in {
    val e = typed(WideText.length(binary, 2))
    e.getClass shouldBe classOf[ScarletUnsupportedFailure]
    e.getMessage shouldBe "length of Binary is not supported"
  }

  "WideText.md5 over an int column" should "raise a typed unsupported failure" in {
    val e = typed(WideText.md5(ints, 2))
    e.getClass shouldBe classOf[ScarletUnsupportedFailure]
    e.getMessage shouldBe "md5 of Int32 is not supported"
  }

  "WideText.slice over an int column" should "raise a typed unsupported failure" in {
    val e = typed(WideText.slice(ints, 1, 1, 2))
    e.getClass shouldBe classOf[ScarletUnsupportedFailure]
    e.getMessage shouldBe "substring of Int32 is not supported"
  }

  "WideText.upper over an int column" should "raise a typed unsupported failure" in {
    val e = typed(WideText.upper(ints, 2))
    e.getClass shouldBe classOf[ScarletUnsupportedFailure]
    e.getMessage shouldBe "upper of Int32 is not supported"
  }

  "WideText.concat over an int column" should "raise a typed unsupported failure" in {
    val e = typed(WideText.concat(ints, texts, skipNull = true, 2))
    e.getClass shouldBe classOf[ScarletUnsupportedFailure]
    e.getMessage shouldBe "concat of Int32 is not supported"
  }

  "SQL length over a binary column" should "still refuse at bind" in {
    val t = Dataset.fromColumns(
      Vector(
        Column.int32("n", Array(1, 2)),
        Column.binary(
          "b",
          Array(
            BinaryBytes("x".getBytes(java.nio.charset.StandardCharsets.UTF_8)),
            BinaryBytes("y".getBytes(java.nio.charset.StandardCharsets.UTF_8)),
          ),
        ),
      ),
    )
    val e =
      try
        Sql.run("select length(b) from t", Map("t" -> t)) match
          case QueryResult.Rows(rows) => rows.collect().toList
          case QueryResult.Value(_, _) => fail("expected rows")
        fail("expected refusal")
      catch case e: IllegalArgumentException => e
    e.getMessage shouldBe "Len(1) does not apply to [Int32,Binary]"
  }
