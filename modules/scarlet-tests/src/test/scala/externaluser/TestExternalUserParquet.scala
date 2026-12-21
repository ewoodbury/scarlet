package externaluser

import java.nio.file.{Files, Path}

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, WideInput}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}

/**
 * The Parquet surface from a package outside `com.ewoodbury.scarlet`: write a wide collection to a
 * path, read it back cell for cell with its nulls, and stream the same file one row group at a
 * time through the batch iterator.
 */
class TestExternalUserParquet extends AnyFunSuite with Matchers:

  ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
  )

  test("ParquetWriter and ParquetReader round-trip a wide collection with nulls") {
    withFile { path =>
      val collection = DistCollection.ofColumns(
        Vector(
          WideInput.nullableInts("id", Array(1, 2, 3), Array(true, false, true)),
          WideInput
            .nullableStrings("name", Array("ada", "bob", "ca\"ry"), Array(true, true, false)),
        ),
        1,
      )
      ParquetWriter.write(collection, path)
      ParquetReader.read(path, schema).collect().map(_.cells).toList shouldBe List(
        List(Cell.Int32(1), Cell.Utf8("ada")),
        List(Cell.Null, Cell.Utf8("bob")),
        List(Cell.Int32(3), Cell.Null),
      )
    }
  }

  test("dates and timestamps round-trip through Parquet") {
    val temporalSchema = Vector(
      ColumnField("day", ColumnKind.Date),
      ColumnField("moment", ColumnKind.Timestamp),
    )
    withFile { path =>
      val collection = DistCollection.ofColumns(
        Vector(
          WideInput.nullableDates("day", Array(19789, -25442, 0), Array(true, false, true)),
          WideInput.nullableTimestamps(
            "moment",
            Array(1709807400_000000L, -500_000L, 0L),
            Array(true, true, false),
          ),
        ),
        1,
      )
      ParquetWriter.write(collection, path)
      ParquetReader.read(path, temporalSchema).collect().map(_.cells).toList shouldBe List(
        List(Cell.Date(19789), Cell.Timestamp(1709807400_000000L)),
        List(Cell.Null, Cell.Timestamp(-500_000L)),
        List(Cell.Date(0), Cell.Null),
      )
    }
  }

  test("ParquetReader.batches streams one row group at a time") {
    withFile { path =>
      val ids = (1 to 10).toArray
      val collection = DistCollection.ofColumns(Vector(WideInput.ints("id", ids)), 1)
      ParquetWriter.write(collection, path, rowGroupRows = 4)
      val iterator = ParquetReader.batches(
        path,
        Vector(ColumnField("id", ColumnKind.Int32)),
      )
      try
        val sizes = iterator.toList.map(batch => DistCollection.ofColumns(batch, 1).collect().size)
        sizes shouldBe List(4, 4, 2)
      finally iterator.close()
    }
  }

  private def withFile(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-external-parquet")
    val file = dir.resolve("data.parquet")
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)
