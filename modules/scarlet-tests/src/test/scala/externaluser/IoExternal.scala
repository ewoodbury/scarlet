package externaluser

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, WideInput}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.io.{CsvReader, CsvWriter, NdjsonReader, NdjsonWriter}

/**
 * The file I/O surface from a package outside `com.ewoodbury.scarlet`: read CSV and NDJSON from a
 * path, write both back, infer a schema, and round-trip values and nulls.
 */
class TestExternalUserIo extends AnyFunSuite with Matchers:

  ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
  )

  test("CsvReader reads a path into a wide collection") {
    withFile("id,name\n1,ada\n2,bob\n") { path =>
      val rows = CsvReader.read(path, schema).collect().map(_.cells).toList
      rows shouldBe List(
        List(Cell.Int32(1), Cell.Utf8("ada")),
        List(Cell.Int32(2), Cell.Utf8("bob")),
      )
    }
  }

  test("NdjsonReader reads a path into a wide collection") {
    withFile("""{"id":1,"name":"ada"}
               |{"id":2,"name":null}
               |""".stripMargin) { path =>
      val rows = NdjsonReader.read(path, schema).collect().map(_.cells).toList
      rows shouldBe List(
        List(Cell.Int32(1), Cell.Utf8("ada")),
        List(
          Cell.Int32(2),
          Cell.Null,
        ),
      )
    }
  }

  test("the writers round-trip values and nulls through a file") {
    val original = DistCollection.ofColumns(
      Vector(
        WideInput.nullableInts("id", Array(1, 2), Array(true, false)),
        WideInput.nullableStrings("name", Array("ada", "bob, \"x\""), Array(true, true)),
      ),
      1,
    )
    withFile("") { path =>
      CsvWriter.write(original, path)
      CsvReader.read(path, schema).collect().map(_.cells).toList shouldBe
        original.collect().map(_.cells).toList
      NdjsonWriter.write(original, path)
      NdjsonReader.read(path, schema).collect().map(_.cells).toList shouldBe
        original.collect().map(_.cells).toList
    }
  }

  test("CsvReader infers a schema from the header and a sample") {
    withFile("id,name\n1,ada\n2,bob\n") { path =>
      CsvReader.infer(path) shouldBe schema
    }
  }

  test("dates and timestamps round-trip through CSV and NDJSON") {
    val temporalSchema = Vector(
      ColumnField("day", ColumnKind.Date),
      ColumnField("moment", ColumnKind.Timestamp),
    )
    val expected = List(
      List(Cell.Date(19789), Cell.Timestamp(1709807400_000000L)),
      List(Cell.Null, Cell.Timestamp(-500_000L)),
    )
    withFile("day,moment\n2024-03-07,2024-03-07T10:30:00\n,1969-12-31T23:59:59.500000\n") { path =>
      CsvReader.read(path, temporalSchema).collect().map(_.cells).toList shouldBe expected
    }
    withFile(
      """{"day":"2024-03-07","moment":"2024-03-07T10:30:00"}
        |{"day":null,"moment":"1969-12-31T23:59:59.500000"}
        |""".stripMargin,
    ) { path =>
      NdjsonReader.read(path, temporalSchema).collect().map(_.cells).toList shouldBe expected
    }
  }

  test("the writers round-trip dates and timestamps through a file") {
    val temporalSchema = Vector(
      ColumnField("day", ColumnKind.Date),
      ColumnField("moment", ColumnKind.Timestamp),
    )
    val original = DistCollection.ofColumns(
      Vector(
        WideInput.nullableDates("day", Array(19789, 0), Array(true, false)),
        WideInput.nullableTimestamps(
          "moment",
          Array(1709807400_000000L, -500_000L),
          Array(true, true),
        ),
      ),
      1,
    )
    withFile("") { path =>
      CsvWriter.write(original, path)
      CsvReader.read(path, temporalSchema).collect().map(_.cells).toList shouldBe
        original.collect().map(_.cells).toList
      NdjsonWriter.write(original, path)
      NdjsonReader.read(path, temporalSchema).collect().map(_.cells).toList shouldBe
        original.collect().map(_.cells).toList
    }
  }

  test("times round-trip through CSV and NDJSON") {
    val timeSchema = Vector(
      ColumnField("id", ColumnKind.Int32),
      ColumnField("clock", ColumnKind.Time),
    )
    val expected = List(
      List(Cell.Int32(1), Cell.Time(3_723_500_000L)),
      List(Cell.Int32(2), Cell.Null),
      List(Cell.Int32(3), Cell.Time(0L)),
    )
    withFile("id,clock\n1,01:02:03.5\n2,\n3,00:00:00\n") { path =>
      CsvReader.read(path, timeSchema).collect().map(_.cells).toList shouldBe expected
    }
    withFile(
      """{"id":1,"clock":"01:02:03.5"}
        |{"id":2,"clock":null}
        |{"id":3,"clock":"00:00:00"}
        |""".stripMargin,
    ) { path =>
      NdjsonReader.read(path, timeSchema).collect().map(_.cells).toList shouldBe expected
    }
    val original = DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3)),
        WideInput.nullableTimes(
          "clock",
          Array(3_723_500_000L, 0L, 0L),
          Array(true, false, true),
        ),
      ),
      1,
    )
    withFile("") { path =>
      CsvWriter.write(original, path)
      CsvReader.read(path, timeSchema).collect().map(_.cells).toList shouldBe
        original.collect().map(_.cells).toList
      NdjsonWriter.write(original, path)
      NdjsonReader.read(path, timeSchema).collect().map(_.cells).toList shouldBe
        original.collect().map(_.cells).toList
    }
  }

  private def withFile(content: String)(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-io-external")
    val file = dir.resolve("data")
    Files.write(file, content.getBytes(StandardCharsets.UTF_8))
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)
