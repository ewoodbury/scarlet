package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{LeafSchema, ParquetFormat}

/**
 * Pins the reader's refusals: a footer that is not there, a footer that lies, a schema that does
 * not match the file column for column, a projection the file cannot honour, and a batch iterator
 * that closes itself when a decode fails and refuses reads afterwards.
 */
class TestParquetErrors extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
  )

  private def sample(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("id", Array(1, 2), Array(true, false)),
        WideInput.nullableStrings("name", Array("ada", "bob"), Array(true, true)),
      ),
      1,
    )

  "a corrupt file" should "refuse a missing tail magic, a short file, and a lying footer length" in {
    withTempPath { path =>
      ParquetWriter.write(sample(), path)
      val bytes = Files.readAllBytes(path)
      val brokenTail = bytes.clone()
      brokenTail(brokenTail.length - 1) = 'X'.toByte
      Files.write(path, brokenTail)
      val tailFailure = intercept[IllegalArgumentException](ParquetReader.read(path, schema))
      tailFailure.getMessage should include("does not end with the Parquet magic")

      Files.write(path, bytes.take(4))
      val shortFailure = intercept[IllegalArgumentException](ParquetReader.read(path, schema))
      shortFailure.getMessage should include("too short")

      val full = bytes.length
      val lyingLength = bytes.clone()
      // The footer length sits in the four bytes before the tail magic.
      lyingLength(full - 8) = 0xff.toByte
      lyingLength(full - 7) = 0xff.toByte
      lyingLength(full - 6) = 0x7f.toByte
      lyingLength(full - 5) = 0x00
      Files.write(path, lyingLength)
      val lengthFailure = intercept[IllegalArgumentException](ParquetReader.read(path, schema))
      lengthFailure.getMessage should include("implausible")
    }
  }

  it should "refuse a file without the leading magic" in {
    withTempPath { path =>
      ParquetWriter.write(sample(), path)
      val bytes = Files.readAllBytes(path)
      val corrupted = bytes.clone()
      corrupted(0) = 'Z'.toByte
      Files.write(path, corrupted)
      val failure = intercept[IllegalArgumentException](ParquetReader.read(path, schema))
      failure.getMessage should include("does not start with the Parquet magic")
    }
  }

  "a schema mismatch" should "name the column count, the name, the kind, and the decimal scale" in {
    withTempPath { path =>
      ParquetWriter.write(sample(), path)
      val count = intercept[IllegalArgumentException](
        ParquetReader.read(path, schema :+ ColumnField("extra", ColumnKind.Int32)),
      )
      count.getMessage should include("the file has 2 columns, the schema declares 3")

      val name = intercept[IllegalArgumentException](
        ParquetReader.read(
          path,
          Vector(
            ColumnField("identifier", ColumnKind.Int32),
            ColumnField("name", ColumnKind.Utf8),
          ),
        ),
      )
      name.getMessage should include(
        "column 0 is 'id' in the file, the schema expects 'identifier'",
      )

      val kind = intercept[IllegalArgumentException](
        ParquetReader.read(
          path,
          Vector(
            ColumnField("id", ColumnKind.Int64),
            ColumnField("name", ColumnKind.Utf8),
          ),
        ),
      )
      kind.getMessage should include("column 'id' is Int32 in the file, the schema expects Int64")

      val decimal = intercept[IllegalArgumentException](
        ParquetReader.read(
          path,
          Vector(
            ColumnField("id", ColumnKind.Int32),
            ColumnField("name", ColumnKind.Decimal(9, 2)),
          ),
        ),
      )
      decimal.getMessage should include(
        "column 'name' is Utf8 in the file, the schema expects Decimal(9, 2)",
      )
    }
  }

  it should "refuse a decimal whose scale disagrees" in {
    val data = DatasetPlans.ofColumns(
      Vector(WideInput.nullableDecimals("amt", 9, 2, Array(150L), Array(true))),
      1,
    )
    withTempPath { path =>
      ParquetWriter.write(data, path)
      val failure = intercept[IllegalArgumentException](
        ParquetReader.read(path, Vector(ColumnField("amt", ColumnKind.Decimal(9, 3)))),
      )
      failure.getMessage should include(
        "Decimal(9, 2) in the file, the schema expects Decimal(9, 3)",
      )
    }
  }

  "a projection" should "refuse an unknown name and a repeated name" in {
    withTempPath { path =>
      ParquetWriter.write(sample(), path)
      val unknown = intercept[IllegalArgumentException](
        ParquetReader.read(path, schema, projection = Some(Vector("nope"))),
      )
      unknown.getMessage should include("projection column 'nope' is not in the schema")

      val repeat = intercept[IllegalArgumentException](
        ParquetReader.read(path, schema, projection = Some(Vector("id", "id"))),
      )
      repeat.getMessage should include("projection names repeat")
    }
  }

  "a filter" should "refuse a column the schema does not have" in {
    withTempPath { path =>
      ParquetWriter.write(sample(), path)
      val failure = intercept[IllegalArgumentException](
        ParquetReader.read(path, schema, filter = Some(RowGroupFilter.notNull("nope"))),
      )
      failure.getMessage should include("filter column 'nope' is not in the schema")
    }
  }

  "a batch iterator" should "close itself when a decode fails and refuse reads afterwards" in {
    withTempPath { path =>
      ParquetWriter.write(sample(), path)
      val bytes = Files.readAllBytes(path)
      // The first page header sits right after the four-byte magic; garbage there fails the
      // decode, and the iterator must close the file before rethrowing.
      val corrupted = bytes.clone()
      corrupted(4) = 0xff.toByte
      corrupted(5) = 0xff.toByte
      corrupted(6) = 0xff.toByte
      Files.write(path, corrupted)
      val iterator = ParquetReader.batches(path, schema)
      intercept[IllegalArgumentException](iterator.hasNext)
      val after = intercept[IllegalStateException](iterator.hasNext)
      after.getMessage should include("the batch iterator is closed")
      iterator.close() // idempotent
      iterator.close()
    }
  }

  "a temporal annotation" should "map DATE and TIMESTAMP, and give the reason for NANOS and INT96" in {
    val date = leaf("d", ParquetFormat.TypeInt32, Some(ParquetFormat.ConvertedDate), None, None)
    date.kind shouldBe ColumnKind.Date
    leaf("d", ParquetFormat.TypeInt32, None, Some(ParquetFormat.LogicalDate), None).kind shouldBe
      ColumnKind.Date

    val micros =
      leaf("t", ParquetFormat.TypeInt64, Some(ParquetFormat.ConvertedTimestampMicros), None, None)
    micros.kind shouldBe ColumnKind.Timestamp
    micros.timestampMillis shouldBe false
    val millis =
      leaf("t", ParquetFormat.TypeInt64, Some(ParquetFormat.ConvertedTimestampMillis), None, None)
    millis.kind shouldBe ColumnKind.Timestamp
    millis.timestampMillis shouldBe true

    leaf(
      "t",
      ParquetFormat.TypeInt64,
      None,
      Some(ParquetFormat.LogicalTimestamp),
      Some(ParquetFormat.UnitMicros),
    ).kind shouldBe ColumnKind.Timestamp
    leaf(
      "t",
      ParquetFormat.TypeInt64,
      None,
      Some(ParquetFormat.LogicalTimestamp),
      Some(ParquetFormat.UnitMillis),
    ).timestampMillis shouldBe true

    val nanos = reason(
      leaf(
        "t",
        ParquetFormat.TypeInt64,
        None,
        Some(ParquetFormat.LogicalTimestamp),
        Some(ParquetFormat.UnitNanos),
      ).kind,
    )
    nanos should include("TIMESTAMP(NANOS)")
    val unitless = reason(
      leaf("t", ParquetFormat.TypeInt64, None, Some(ParquetFormat.LogicalTimestamp), None).kind,
    )
    unitless should include("without a readable unit")
    val int96 = reason(
      leaf("t", ParquetFormat.TypeInt96, None, None, None).kind,
    )
    int96 should include("INT96")
  }

  private def reason(kind: ColumnKind): String = kind match
    case ColumnKind.Unsupported(reason) => reason
    case other => fail(s"expected an unsupported kind, got $other")

  private def leaf(
      name: String,
      physical: Int,
      converted: Option[Int],
      logical: Option[Int],
      unit: Option[Int],
  ): LeafSchema =
    LeafSchema(name, physical, optional = true, None, converted, logical, None, None, unit)

  private def withTempPath(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-errors")
    val file = dir.resolve("data.parquet")
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

end TestParquetErrors
