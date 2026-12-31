package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Assignment 1169: `ParquetWriter` NULLs against the DuckDB oracle — NULLs in every supported type
 * in a mixed table, an all-NULL column table, and a zero-row table. DuckDB reads the written files
 * back with the same values, types, and nullability. A zero-row write is refused by name: the
 * schema comes from the first row, so there is nothing to keep. Value and description checks
 * follow `TestParquetAllKindsSuite`; edge values and infinities are covered by 1011.
 */
final class TestParquetWriterNullsDuckdb1169
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val schema = Vector(
    ColumnField("i32", ColumnKind.Int32),
    ColumnField("i64", ColumnKind.Int64),
    ColumnField("f64", ColumnKind.Float64),
    ColumnField("f32", ColumnKind.Float32),
    ColumnField("ok", ColumnKind.Bool),
    ColumnField("txt", ColumnKind.Utf8),
    ColumnField("dec", ColumnKind.Decimal(9, 2)),
    ColumnField("day", ColumnKind.Date),
    ColumnField("ts", ColumnKind.Timestamp),
    ColumnField("bin", ColumnKind.Binary),
    ColumnField("uid", ColumnKind.Uuid),
  )

  private def mixed: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("i32", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Null, Cell.Int32(-2), Cell.Null)),
      input(
        "i64",
        ColumnKind.Int64,
        Vector(Cell.Null, Cell.Int64(20L), Cell.Null, Cell.Int64(-20L)),
      ),
      input(
        "f64",
        ColumnKind.Float64,
        Vector(Cell.Float64(1.5), Cell.Null, Cell.Float64(-2.5), Cell.Null),
      ),
      input(
        "f32",
        ColumnKind.Float32,
        Vector(Cell.Float32(1.5f), Cell.Null, Cell.Float32(-2.5f), Cell.Null),
      ),
      input(
        "ok",
        ColumnKind.Bool,
        Vector(Cell.Bool(true), Cell.Null, Cell.Bool(false), Cell.Null),
      ),
      input("txt", ColumnKind.Utf8, Vector(Cell.Utf8("a"), Cell.Null, Cell.Utf8("b"), Cell.Null)),
      input(
        "dec",
        ColumnKind.Decimal(9, 2),
        Vector(Cell.Decimal(9, 2, 123L), Cell.Null, Cell.Decimal(9, 2, -456L), Cell.Null),
      ),
      input("day", ColumnKind.Date, Vector(Cell.Date(19782), Cell.Null, Cell.Date(-1), Cell.Null)),
      input(
        "ts",
        ColumnKind.Timestamp,
        Vector(Cell.Timestamp(1000L), Cell.Null, Cell.Timestamp(-1000L), Cell.Null),
      ),
      input(
        "bin",
        ColumnKind.Binary,
        Vector(
          Cell.Binary(BinaryBytes(Array[Byte](1, 2))),
          Cell.Null,
          Cell.Binary(BinaryBytes.empty),
          Cell.Null,
        ),
      ),
      input(
        "uid",
        ColumnKind.Uuid,
        Vector(Cell.Uuid(1L, 2L), Cell.Null, Cell.Uuid(3L, 4L), Cell.Null),
      ),
    ),
    2,
  )

  private def duckQuery(path: Path, sql: String): List[List[String]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val rs = statement.executeQuery(sql.replace("{p}", path.toString))
        try
          def loop(acc: List[List[String]]): List[List[String]] =
            if rs.next() then
              val parts = Vector.tabulate(rs.getMetaData.getColumnCount) { i =>
                val value = rs.getObject(i + 1)
                if rs.wasNull() then "Null"
                else
                  value match
                    case text: String => text
                    case other => String.valueOf(other)
              }
              loop(parts.toList :: acc)
            else acc
          loop(List.empty).reverse
        finally rs.close()
      finally statement.close()
    finally connection.close()

  private def duckRows(path: Path): List[List[String]] =
    duckQuery(
      path,
      "select i32, i64, f64, f32, ok, txt, dec, day::varchar, ts::varchar, hex(bin), uid::varchar " +
        "from read_parquet('{p}') order by i32 nulls first, i64",
    )

  private def described(path: Path): List[List[String]] =
    duckQuery(path, "describe select * from read_parquet('{p}')")

  private val expectedTypes = List(
    List("i32", "INTEGER", "YES"),
    List("i64", "BIGINT", "YES"),
    List("f64", "DOUBLE", "YES"),
    List("f32", "FLOAT", "YES"),
    List("ok", "BOOLEAN", "YES"),
    List("txt", "VARCHAR", "YES"),
    List("dec", "DECIMAL(9,2)", "YES"),
    List("day", "DATE", "YES"),
    List("ts", "TIMESTAMP", "YES"),
    List("bin", "BLOB", "YES"),
    List("uid", "UUID", "YES"),
  )

  "ParquetWriter with NULLs in every type" should "read back identically in DuckDB" in {
    val dir = Files.createTempDirectory("writer-nulls-1169")
    try
      val path = dir.resolve("mixed.parquet")
      ParquetWriter.write(mixed, path, rowGroupRows = 2)
      ParquetReader.read(path, schema).collect().toList.map(_.cells) shouldBe List(
        Vector(
          Cell.Int32(1),
          Cell.Null,
          Cell.Float64(1.5),
          Cell.Float32(1.5f),
          Cell.Bool(true),
          Cell.Utf8("a"),
          Cell.Decimal(9, 2, 123L),
          Cell.Date(19782),
          Cell.Timestamp(1000L),
          Cell.Binary(BinaryBytes(Array[Byte](1, 2))),
          Cell.Uuid(1L, 2L),
        ),
        Vector(
          Cell.Null,
          Cell.Int64(20L),
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
        ),
        Vector(
          Cell.Int32(-2),
          Cell.Null,
          Cell.Float64(-2.5),
          Cell.Float32(-2.5f),
          Cell.Bool(false),
          Cell.Utf8("b"),
          Cell.Decimal(9, 2, -456L),
          Cell.Date(-1),
          Cell.Timestamp(-1000L),
          Cell.Binary(BinaryBytes.empty),
          Cell.Uuid(3L, 4L),
        ),
        Vector(
          Cell.Null,
          Cell.Int64(-20L),
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
          Cell.Null,
        ),
      )
      duckRows(path) shouldBe List(
        List(
          "Null",
          "-20",
          "Null",
          "Null",
          "Null",
          "Null",
          "Null",
          "Null",
          "Null",
          "Null",
          "Null",
        ),
        List("Null", "20", "Null", "Null", "Null", "Null", "Null", "Null", "Null", "Null", "Null"),
        List(
          "-2",
          "Null",
          "-2.5",
          "-2.5",
          "false",
          "b",
          "-4.56",
          "1969-12-31",
          "1969-12-31 23:59:59.999",
          "",
          "00000000-0000-0003-0000-000000000004",
        ),
        List(
          "1",
          "Null",
          "1.5",
          "1.5",
          "true",
          "a",
          "1.23",
          "2024-02-29",
          "1970-01-01 00:00:00.001",
          "0102",
          "00000000-0000-0001-0000-000000000002",
        ),
      )
      described(path).map(_.take(3)) shouldBe expectedTypes
    finally
      Files.deleteIfExists(dir.resolve("mixed.parquet"))
      Files.deleteIfExists(dir)
  }

  "an all-NULL column table" should "read back as all NULLs in both engines" in {
    val dir = Files.createTempDirectory("writer-allnull-1169")
    try
      val allNull = DatasetPlans.ofColumns(
        schema.map(f => input(f.name, f.kind, Vector(Cell.Null, Cell.Null, Cell.Null))),
        1,
      )
      val path = dir.resolve("allnull.parquet")
      ParquetWriter.write(allNull, path, rowGroupRows = 2)
      ParquetReader.read(path, schema).collect().toList.map(_.cells) shouldBe List.fill(3)(
        Vector.fill(11)(Cell.Null),
      )
      duckRows(path) shouldBe List.fill(3)(List.fill(11)("Null"))
      described(path).map(_.take(3)) shouldBe expectedTypes
    finally
      Files.deleteIfExists(dir.resolve("allnull.parquet"))
      Files.deleteIfExists(dir)
  }

  "a zero-row write" should "write an empty Parquet file with the full schema" in {
    val dir = Files.createTempDirectory("writer-empty-1169")
    val path = dir.resolve("empty.parquet")
    try
      val empty =
        DatasetPlans.ofColumns(schema.map(f => input(f.name, f.kind, Vector.empty[Cell])), 1)
      ParquetWriter.write(empty, path)
      ParquetReader.read(path, schema).collect().toList.isEmpty shouldBe true
      duckRows(path) shouldBe Nil
      described(path).map(_.take(3)) shouldBe expectedTypes
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)
  }
