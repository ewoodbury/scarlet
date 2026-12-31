package com.ewoodbury.scarlet.parquet

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.Texts
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, ScarletUserFailure}
import com.ewoodbury.scarlet.parquet.internal.*

/**
 * Typed errors for corrupt Parquet column buffers (assignment 1295): out-of-range dictionary
 * indexes and a MILLIS timestamp whose x1000 leaves the micros range, plus the TIME buffer's
 * millis scaling. Each assertion pins the exact exception class and message.
 */
class TestParquetColumnBufferErrors1295 extends AnyFlatSpec with Matchers:

  private def caughtBy(body: => Any): Throwable =
    intercept[Exception](body)

  "addIndexedInts" should "reject a negative dictionary index as a user failure" in {
    val error =
      caughtBy(new Int32Buffer("v").addIndexedInts(Array(1L, 2L), Array(-1), 1, "page 0"))
    error.getClass shouldBe classOf[ScarletUserFailure]
    error.getMessage shouldBe "page 0: dictionary index -1 is outside the 2-entry dictionary"
  }

  it should "reject a dictionary index equal to the dictionary size as a user failure" in {
    val error = caughtBy(new Int32Buffer("v").addIndexedInts(Array(1L, 2L), Array(2), 1, "page 1"))
    error.getClass shouldBe classOf[ScarletUserFailure]
    error.getMessage shouldBe "page 1: dictionary index 2 is outside the 2-entry dictionary"
  }

  "addIndexedLongs" should "reject a negative dictionary index as a user failure" in {
    val error =
      caughtBy(new Int64Buffer("v").addIndexedLongs(Array(1L, 2L), Array(-1), 1, "page 2"))
    error.getClass shouldBe classOf[ScarletUserFailure]
    error.getMessage shouldBe "page 2: dictionary index -1 is outside the 2-entry dictionary"
  }

  it should "reject a dictionary index equal to the dictionary size as a user failure" in {
    val error =
      caughtBy(new Int64Buffer("v").addIndexedLongs(Array(1L, 2L), Array(2), 1, "page 3"))
    error.getClass shouldBe classOf[ScarletUserFailure]
    error.getMessage shouldBe "page 3: dictionary index 2 is outside the 2-entry dictionary"
  }

  "addIndexedStrings" should "reject a negative dictionary index as a user failure" in {
    val error =
      caughtBy(
        new Utf8Buffer("v").addIndexedStrings(Texts.of(Array("a", "b")), Array(-1), 1, "page 4"),
      )
    error.getClass shouldBe classOf[ScarletUserFailure]
    error.getMessage shouldBe "page 4: dictionary index -1 is outside the 2-entry dictionary"
  }

  it should "reject a dictionary index equal to the dictionary size as a user failure" in {
    val error =
      caughtBy(
        new Utf8Buffer("v").addIndexedStrings(Texts.of(Array("a", "b")), Array(2), 1, "page 5"),
      )
    error.getClass shouldBe classOf[ScarletUserFailure]
    error.getMessage shouldBe "page 5: dictionary index 2 is outside the 2-entry dictionary"
  }

  "TimestampBuffer" should "reject a millis value above the micros range as a user failure" in {
    val error = caughtBy(new TimestampBuffer("ts", millis = true).add(Long.MaxValue / 1000L + 1L))
    error.getClass shouldBe classOf[ScarletUserFailure]
    error.getMessage shouldBe
      s"column 'ts' is a TIMESTAMP of ${Long.MaxValue / 1000L + 1L} millis, whose x1000 leaves the micros range"
  }

  it should "reject a millis value below the micros range as a user failure" in {
    val error = caughtBy(new TimestampBuffer("ts", millis = true).add(Long.MinValue / 1000L - 1L))
    error.getClass shouldBe classOf[ScarletUserFailure]
    error.getMessage shouldBe
      s"column 'ts' is a TIMESTAMP of ${Long.MinValue / 1000L - 1L} millis, whose x1000 leaves the micros range"
  }

  it should "accept millis values at the edges of the micros range" in {
    val buffer = new TimestampBuffer("ts", millis = true)
    buffer.add(Long.MaxValue / 1000L)
    buffer.add(Long.MinValue / 1000L)
    buffer.rows shouldBe 2
  }

  "ColumnBuffer.of" should "map a TIME column to a TimeBuffer that scales millis" in {
    val leaf =
      LeafSchema(
        "t",
        physical = 1,
        optional = false,
        typeLength = None,
        converted = Some(ParquetFormat.ConvertedTimeMillis),
        logical = None,
        decimalPrecision = None,
        decimalScale = None,
        timestampUnit = None,
      )
    ColumnBuffer.of(ColumnField("t", ColumnKind.Time), leaf) match
      case typed: TimeBuffer =>
        typed.add(1234L)
        typed.input.toColumn.cell(0) shouldBe Cell.Time(1_234_000L)
      case other => fail(s"expected a TimeBuffer, got $other")
  }
