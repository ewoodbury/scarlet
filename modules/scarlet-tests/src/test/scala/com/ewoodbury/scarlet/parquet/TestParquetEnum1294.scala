package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.LeafSchema
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Flat Parquet ENUM columns read as text (assignment 1294). The writer emits UTF8; the fixtures
 * below patch the footer's annotation bytes to the ENUM forms, since no writer here emits them.
 * The Thrift compact layout the patch relies on: the converted-type field header `0x25` with a
 * zigzag value, then the logical-type union header `0x4C` with the member byte `(member << 4) |
 * 0x0C`, then two stops.
 */
final class TestParquetEnum1294 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(ColumnField("e", ColumnKind.Utf8))

  private def leaf(physical: Int, converted: Option[Int], logical: Option[Int]): LeafSchema =
    LeafSchema(
      "e",
      physical,
      optional = true,
      typeLength = None,
      converted,
      logical,
      decimalPrecision = None,
      decimalScale = None,
      timestampUnit = None,
    )

  "LeafSchema.kind" should "map a BYTE_ARRAY ENUM leaf to Utf8 for every annotation form" in {
    leaf(6, Some(4), None).kind shouldBe ColumnKind.Utf8
    leaf(6, None, Some(4)).kind shouldBe ColumnKind.Utf8
    leaf(6, Some(4), Some(4)).kind shouldBe ColumnKind.Utf8
  }

  it should "still refuse an ENUM annotation on a non-BYTE_ARRAY physical type" in {
    leaf(1, Some(4), None).kind match
      case ColumnKind.Unsupported(reason) => reason should include("column 'e'")
      case other => fail(s"expected an unsupported kind, got $other")
  }

  private enum Annotation:
    case ConvertedOnly, LogicalOnly, Both

  private def patchFooter(bytes: Array[Byte], annotation: Annotation): Array[Byte] =
    val footerLength =
      java.nio.ByteBuffer
        .wrap(bytes, bytes.length - 8, 4)
        .order(java.nio.ByteOrder.LITTLE_ENDIAN)
        .getInt
    val start = bytes.length - 8 - footerLength
    val footer = bytes.slice(start, start + footerLength)
    val pattern =
      Array(0x25.toByte, 0x00.toByte, 0x4c.toByte, 0x1c.toByte, 0x00.toByte, 0x00.toByte)
    val at =
      footer.indices.iterator
        .takeWhile(scan => scan + pattern.length <= footer.length)
        .find(scan => pattern.indices.forall(offset => footer(scan + offset) == pattern(offset)))
        .getOrElse(fail("Utf8 footer annotation pattern not found"))
    val patched =
      annotation match
        case Annotation.Both =>
          val both = footer.clone()
          both(at + 1) = 0x08.toByte
          both(at + 3) = 0x4c.toByte
          both
        case Annotation.ConvertedOnly =>
          val converted = footer.clone()
          converted(at + 1) = 0x08.toByte
          converted.slice(0, at + 2) ++ converted.slice(at + 6, converted.length)
        case Annotation.LogicalOnly =>
          footer.slice(0, at) ++
            Array(0x6c.toByte, 0x4c.toByte, 0x00.toByte, 0x00.toByte) ++ footer.slice(
              at + 6,
              footer.length,
            )
    val out =
      java.nio.ByteBuffer
        .allocate(start + patched.length + 8)
        .order(java.nio.ByteOrder.LITTLE_ENDIAN)
    out.put(bytes, 0, start)
    out.put(patched)
    out.putInt(patched.length)
    out.put("PAR1".getBytes(java.nio.charset.StandardCharsets.US_ASCII))
    out.array()

  private def writeEnumFile(
      path: Path,
      values: Vector[Option[String]],
      annotation: Annotation,
  ): Unit =
    val column = Column.nullableUtf8(
      "e",
      values.map(_.getOrElse("")).toArray,
      values.map(_.isDefined).toArray,
    )
    ParquetWriter.write(Dataset.fromColumns(Vector(column)), path)
    val patched = patchFooter(Files.readAllBytes(path), annotation)
    Files.write(path, patched)

  private def readCells(path: Path): Vector[Cell] =
    ParquetReader.read(path, schema).collect().toVector.flatMap(_.cells)

  private def duckCells(path: Path): Vector[Cell] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val results = statement.executeQuery(
          s"select cast(e as varchar) from read_parquet('${path.toString}')",
        )
        try
          def loop(acc: Vector[Cell]): Vector[Cell] =
            if results.next() then
              val value = results.getString(1)
              loop(acc :+ (if results.wasNull() then Cell.Null else Cell.Utf8(value)))
            else acc
          loop(Vector.empty[Cell])
        finally results.close()
      finally statement.close()
    finally connection.close()

  private def sorted(cells: Vector[Cell]): Vector[Cell] =
    cells.sortBy {
      case Cell.Null => (0, "")
      case Cell.Utf8(value) => (1, value)
      case _ => (2, "")
    }

  private val sample: Vector[Option[String]] =
    Vector(
      Some("alpha"),
      Some("beta"),
      Some("alpha"),
      Some(""),
      Some("café"),
      Some("日本"),
      None,
      Some("beta"),
      Some("gamma"),
    )

  "ENUM columns" should "read as Utf8 through ParquetReader and match DuckDB" in {
    Annotation.values.foreach { annotation =>
      val dir = Files.createTempDirectory("parquet-enum-1294")
      val path = dir.resolve(s"$annotation.parquet")
      writeEnumFile(path, sample, annotation)
      val cells = readCells(path)
      cells.map {
        case Cell.Utf8(value) => Some(value)
        case Cell.Null => None
        case other => fail(s"unexpected cell $other")
      } shouldBe sample
      // DuckDB's JDBC driver replaces non-ASCII enum labels, so cross-check the ASCII subset.
      val ascii =
        sample.filter(value => value.forall(_.forall(_.toInt < 128)))
      val asciiPath = dir.resolve(s"$annotation-ascii.parquet")
      writeEnumFile(asciiPath, ascii, annotation)
      sorted(readCells(asciiPath)) shouldBe sorted(duckCells(asciiPath))
    }
  }

  it should "read as Utf8 through batches" in {
    val dir = Files.createTempDirectory("parquet-enum-1294")
    val path = dir.resolve("both.parquet")
    writeEnumFile(path, sample, Annotation.Both)
    val batches = ParquetReader.batches(path, schema)
    val cells =
      try
        batches.toVector.flatMap(batch =>
          Dataset.fromColumns(batch).collect().toVector.flatMap(_.cells),
        )
      finally batches.close()
    cells shouldBe sample.map {
      case Some(value) => Cell.Utf8(value)
      case None => Cell.Null
    }
  }

  it should "answer SQL filter, equality and ORDER BY over an ENUM column" in {
    val dir = Files.createTempDirectory("parquet-enum-1294")
    val path = dir.resolve("both.parquet")
    writeEnumFile(path, sample, Annotation.Both)
    val source = ParquetReader.source(path, schema)
    val tables = Map("t" -> Dataset.fromSource(source))
    def cells(sql: String): Vector[Vector[Cell]] =
      Sql.run(sql, tables) match
        case QueryResult.Rows(rows) => rows.collect().toVector.map(_.cells)
        case other => fail(s"expected rows, got $other")
    cells("select e from t where e = 'café'") shouldBe Vector(Vector(Cell.Utf8("café")))
    cells("select e from t where e is null") shouldBe Vector(Vector(Cell.Null))
    cells("select e from t where e in ('beta', 'gamma') order by e") shouldBe Vector(
      Vector(Cell.Utf8("beta")),
      Vector(Cell.Utf8("beta")),
      Vector(Cell.Utf8("gamma")),
    )
    cells("select e from t order by e") shouldBe Vector(
      Vector(Cell.Utf8("")),
      Vector(Cell.Utf8("alpha")),
      Vector(Cell.Utf8("alpha")),
      Vector(Cell.Utf8("beta")),
      Vector(Cell.Utf8("beta")),
      Vector(Cell.Utf8("café")),
      Vector(Cell.Utf8("gamma")),
      Vector(Cell.Utf8("日本")),
      Vector(Cell.Null),
    )
  }

  it should "read a PLAIN-encoded ENUM column" in {
    val dir = Files.createTempDirectory("parquet-enum-1294")
    val path = dir.resolve("plain.parquet")
    val values: Vector[Option[String]] =
      Vector.tabulate(20001)(row => Some(Array("alpha", "beta", "café", "日本")(row % 4)))
    writeEnumFile(path, values, Annotation.LogicalOnly)
    readCells(path).map {
      case Cell.Utf8(value) => Some(value)
      case other => fail(s"unexpected cell $other")
    } shouldBe values
  }

  it should "read an empty ENUM file written by DuckDB" in {
    val dir = Files.createTempDirectory("parquet-enum-1294")
    val path = dir.resolve("duckdb-empty.parquet")
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val _ = statement.execute(
          "copy (select cast(null as enum('alpha','beta')) as e where false) to " +
            s"'${path.toString}' (format parquet)",
        )
      finally statement.close()
    finally connection.close()
    readCells(path) shouldBe Vector.empty[Cell]
  }
