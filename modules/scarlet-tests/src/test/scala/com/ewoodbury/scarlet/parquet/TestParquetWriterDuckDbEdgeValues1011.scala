package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Parquet writer edge values against the DuckDB oracle: `ParquetWriter` writes a flat dataset,
 * then both Scarlet and DuckDB read the same file back. Pins all-null and mixed-null booleans at
 * lengths around multiples of 8, integer extremes, empty and supplementary-Unicode strings, empty
 * and non-empty binary values, signed zero, infinities and NaN in FLOAT and DOUBLE (raw bits, so
 * `-0.0` and the NaN payload survive), negative decimals, dictionary and plain encodings, and the
 * compression options. A zero-row collection is refused by name: the schema comes from the first
 * row, so there is nothing to keep.
 */
final class TestParquetWriterDuckDbEdgeValues1011
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private def key(n: Int): Column = Column.int32("k", Array.tabulate(n)(i => i))

  /** DuckDB's reading of the file, encoded as text (decimals unscaled, binary as hex). */
  private def duckCells(path: Path, cols: Int, binary: Boolean): List[String] =
    val query =
      if binary then s"select k, hex(b) from read_parquet('${path.toString}') order by k"
      else s"select * from read_parquet('${path.toString}') order by 1"
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val rs = statement.executeQuery(query)
        try
          def loop(acc: List[String]): List[String] =
            if rs.next() then
              val parts = Vector.tabulate(cols) { i =>
                val value = rs.getObject(i + 1)
                if rs.wasNull() then "Null"
                else
                  value match
                    case v: java.lang.Double =>
                      s"Float64(${java.lang.Double.doubleToRawLongBits(v.doubleValue())})"
                    case v: java.lang.Float =>
                      s"Float32(${java.lang.Float.floatToRawIntBits(v.floatValue())})"
                    case v: java.lang.Integer => s"Int32(${v.intValue()})"
                    case v: java.lang.Long => s"Int64(${v.longValue()})"
                    case v: java.lang.Boolean => s"Bool(${v.booleanValue()})"
                    case v: String => if binary && i == 1 then s"BinaryHex($v)" else s"Utf8($v)"
                    case v: java.math.BigDecimal => s"Decimal(${v.unscaledValue().toString})"
                    case _ => "?"
              }
              loop(parts.mkString("|") :: acc)
            else acc
          loop(List.empty).reverse
        finally rs.close()
      finally statement.close()
    finally connection.close()

  private def roundTrip(
      columns: Vector[Column],
      schema: Vector[ColumnField],
      compression: ParquetCompression,
      binary: Boolean,
  ): (List[Vector[Cell]], List[String]) =
    val dir = Files.createTempDirectory("scarlet-parquet-1011")
    val path = dir.resolve("data.parquet")
    try
      ParquetWriter.write(Dataset.fromColumns(columns), path, compression = compression)
      val scarlet = ParquetReader.read(path, schema).collect().toList.map(_.cells)
      (scarlet, duckCells(path, schema.size, binary))
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)

  private def rowsOf(cells: Vector[Cell]*): List[Vector[Cell]] = cells.toList

  private def duckRows(encoded: (String, String)*): List[String] =
    encoded.map((first, second) => first + "|" + second).toList

  private def agree(
      columns: Vector[Column],
      schema: Vector[ColumnField],
      expected: List[Vector[Cell]],
      expectedDuck: List[String],
      compression: ParquetCompression = ParquetCompression.Uncompressed,
      binary: Boolean = false,
  ): Unit =
    val (scarlet, duck) = roundTrip(columns, schema, compression, binary)
    scarlet shouldBe expected
    duck shouldBe expectedDuck

  "all-null booleans at eight rows" should "read back as nulls" in {
    agree(
      Vector(key(8), Column.nullableBool("b", Array.fill(8)(true), Array.fill(8)(false))),
      Vector(ColumnField("k", ColumnKind.Int32), ColumnField("b", ColumnKind.Bool)),
      Array.tabulate(8)(i => Vector(Cell.Int32(i), Cell.Null)).toList,
      Array.tabulate(8)(i => s"Int32($i)|Null").toList,
    )
  }

  "mixed-null booleans at nine rows" should "keep values and nulls" in {
    agree(
      Vector(
        key(9),
        Column.nullableBool(
          "b",
          Array(true, false, true, false, true, false, true, false, true),
          Array(true, true, false, true, false, true, true, false, true),
        ),
      ),
      Vector(ColumnField("k", ColumnKind.Int32), ColumnField("b", ColumnKind.Bool)),
      List(
        Vector(Cell.Int32(0), Cell.Bool(true)),
        Vector(Cell.Int32(1), Cell.Bool(false)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Bool(false)),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Bool(false)),
        Vector(Cell.Int32(6), Cell.Bool(true)),
        Vector(Cell.Int32(7), Cell.Null),
        Vector(Cell.Int32(8), Cell.Bool(true)),
      ),
      List(
        "Int32(0)|Bool(true)",
        "Int32(1)|Bool(false)",
        "Int32(2)|Null",
        "Int32(3)|Bool(false)",
        "Int32(4)|Null",
        "Int32(5)|Bool(false)",
        "Int32(6)|Bool(true)",
        "Int32(7)|Null",
        "Int32(8)|Bool(true)",
      ),
    )
  }

  "LONG extremes" should "keep both ends" in {
    agree(
      Vector(key(4), Column.int64("v", Array(Long.MinValue, Long.MaxValue, 0L, -1L))),
      Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Int64)),
      rowsOf(
        Vector(Cell.Int32(0), Cell.Int64(Long.MinValue)),
        Vector(Cell.Int32(1), Cell.Int64(Long.MaxValue)),
        Vector(Cell.Int32(2), Cell.Int64(0L)),
        Vector(Cell.Int32(3), Cell.Int64(-1L)),
      ),
      duckRows(
        "Int32(0)" -> "Int64(-9223372036854775808)",
        "Int32(1)" -> "Int64(9223372036854775807)",
        "Int32(2)" -> "Int64(0)",
        "Int32(3)" -> "Int64(-1)",
      ),
    )
  }

  "INT extremes" should "keep both ends" in {
    agree(
      Vector(key(4), Column.int32("v", Array(Int.MinValue, Int.MaxValue, 0, -1))),
      Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Int32)),
      rowsOf(
        Vector(Cell.Int32(0), Cell.Int32(Int.MinValue)),
        Vector(Cell.Int32(1), Cell.Int32(Int.MaxValue)),
        Vector(Cell.Int32(2), Cell.Int32(0)),
        Vector(Cell.Int32(3), Cell.Int32(-1)),
      ),
      duckRows(
        "Int32(0)" -> "Int32(-2147483648)",
        "Int32(1)" -> "Int32(2147483647)",
        "Int32(2)" -> "Int32(0)",
        "Int32(3)" -> "Int32(-1)",
      ),
    )
  }

  "empty and Unicode strings" should "keep the supplementary character" in {
    agree(
      Vector(
        key(6),
        Column.nullableUtf8(
          "s",
          Array("", "é", "\ud83d\ude00", "z", "a", ""),
          Array(true, true, true, true, false, true),
        ),
      ),
      Vector(ColumnField("k", ColumnKind.Int32), ColumnField("s", ColumnKind.Utf8)),
      List(
        Vector(Cell.Int32(0), Cell.Utf8("")),
        Vector(Cell.Int32(1), Cell.Utf8("é")),
        Vector(Cell.Int32(2), Cell.Utf8("\ud83d\ude00")),
        Vector(Cell.Int32(3), Cell.Utf8("z")),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Utf8("")),
      ),
      List(
        "Int32(0)|Utf8()",
        "Int32(1)|Utf8(é)",
        "Int32(2)|Utf8(\ud83d\ude00)",
        "Int32(3)|Utf8(z)",
        "Int32(4)|Null",
        "Int32(5)|Utf8()",
      ),
    )
  }

  "empty and non-empty binary values" should "keep every byte" in {
    agree(
      Vector(
        key(4),
        Column.nullableBinary(
          "b",
          Array(
            BinaryBytes.empty,
            BinaryBytes(Array(1, 2, 127, -1)),
            BinaryBytes.empty,
            BinaryBytes(Array(0)),
          ),
          Array(true, true, false, true),
        ),
      ),
      Vector(ColumnField("k", ColumnKind.Int32), ColumnField("b", ColumnKind.Binary)),
      List(
        Vector(Cell.Int32(0), Cell.Binary(BinaryBytes.empty)),
        Vector(Cell.Int32(1), Cell.Binary(BinaryBytes(Array(1, 2, 127, -1)))),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Binary(BinaryBytes(Array(0)))),
      ),
      List(
        "Int32(0)|BinaryHex()",
        "Int32(1)|BinaryHex(01027FFF)",
        "Int32(2)|Null",
        "Int32(3)|BinaryHex(00)",
      ),
      binary = true,
    )
  }

  /** Raw-bit text for a float cell, so `-0.0` and the NaN payload compare exactly. */
  private def bitText(cell: Cell): String =
    cell match
      case Cell.Int32(v) => s"Int32($v)"
      case Cell.Float64(v) => s"Float64(${java.lang.Double.doubleToRawLongBits(v)})"
      case Cell.Float32(v) => s"Float32(${java.lang.Float.floatToRawIntBits(v)})"
      case other => throw new IllegalArgumentException(s"not a float test cell: $other")

  "DOUBLE specials" should "keep signed zero, infinities and NaN bits" in {
    val values =
      Array(-0.0, 0.0, Double.PositiveInfinity, Double.NegativeInfinity, Double.NaN, 1.5)
    val (scarlet, duck) = roundTrip(
      Vector(key(6), Column.float64("f", values)),
      Vector(ColumnField("k", ColumnKind.Int32), ColumnField("f", ColumnKind.Float64)),
      ParquetCompression.Uncompressed,
      binary = false,
    )
    val expected = values.zipWithIndex
      .map((v, i) => s"Int32($i)|Float64(${java.lang.Double.doubleToRawLongBits(v)})")
      .toList
    scarlet.map(_.map(bitText).mkString("|")) shouldBe expected
    duck shouldBe expected
  }

  "FLOAT specials" should "keep signed zero, infinities and NaN bits" in {
    val values =
      Array(-0.0f, 0.0f, Float.PositiveInfinity, Float.NegativeInfinity, Float.NaN, 1.5f)
    val (scarlet, duck) = roundTrip(
      Vector(key(6), Column.float32("f", values)),
      Vector(ColumnField("k", ColumnKind.Int32), ColumnField("f", ColumnKind.Float32)),
      ParquetCompression.Uncompressed,
      binary = false,
    )
    val expected = values.zipWithIndex
      .map((v, i) => s"Int32($i)|Float32(${java.lang.Float.floatToRawIntBits(v)})")
      .toList
    scarlet.map(_.map(bitText).mkString("|")) shouldBe expected
    duck shouldBe expected
  }

  "negative DECIMAL(10,3) values" should "keep the unscaled sign" in {
    agree(
      Vector(key(4), Column.decimal("d", 10, 3, Array(-12345L, 0L, 123456789L, -9999999999L))),
      Vector(ColumnField("k", ColumnKind.Int32), ColumnField("d", ColumnKind.Decimal(10, 3))),
      List(
        Vector(Cell.Int32(0), Cell.Decimal(10, 3, -12345L)),
        Vector(Cell.Int32(1), Cell.Decimal(10, 3, 0L)),
        Vector(Cell.Int32(2), Cell.Decimal(10, 3, 123456789L)),
        Vector(Cell.Int32(3), Cell.Decimal(10, 3, -9999999999L)),
      ),
      duckRows(
        "Int32(0)" -> "Decimal(-12345)",
        "Int32(1)" -> "Decimal(0)",
        "Int32(2)" -> "Decimal(123456789)",
        "Int32(3)" -> "Decimal(-9999999999)",
      ),
    )
  }

  "DECIMAL(18,0) extremes" should "keep eighteen-digit values" in {
    agree(
      Vector(
        key(3),
        Column.decimal("d", 18, 0, Array(-999999999999999999L, 0L, 999999999999999999L)),
      ),
      Vector(ColumnField("k", ColumnKind.Int32), ColumnField("d", ColumnKind.Decimal(18, 0))),
      List(
        Vector(Cell.Int32(0), Cell.Decimal(18, 0, -999999999999999999L)),
        Vector(Cell.Int32(1), Cell.Decimal(18, 0, 0L)),
        Vector(Cell.Int32(2), Cell.Decimal(18, 0, 999999999999999999L)),
      ),
      duckRows(
        "Int32(0)" -> "Decimal(-999999999999999999)",
        "Int32(1)" -> "Decimal(0)",
        "Int32(2)" -> "Decimal(999999999999999999)",
      ),
    )
  }

  "many distinct strings" should "fall back past the dictionary and read back" in {
    val values = Array.tabulate(300)(i => s"v$i")
    agree(
      Vector(key(300), Column.utf8("s", values)),
      Vector(ColumnField("k", ColumnKind.Int32), ColumnField("s", ColumnKind.Utf8)),
      values.zipWithIndex.map((v, i) => Vector(Cell.Int32(i), Cell.Utf8(v))).toList,
      values.zipWithIndex.map((v, i) => s"Int32($i)|Utf8($v)").toList,
    )
  }

  "low-cardinality strings" should "read back through the dictionary" in {
    val values = Array.tabulate(16)(i => if i % 2 == 0 then "a" else "b")
    agree(
      Vector(key(16), Column.utf8("s", values)),
      Vector(ColumnField("k", ColumnKind.Int32), ColumnField("s", ColumnKind.Utf8)),
      values.zipWithIndex.map((v, i) => Vector(Cell.Int32(i), Cell.Utf8(v))).toList,
      values.zipWithIndex.map((v, i) => s"Int32($i)|Utf8($v)").toList,
    )
  }

  "mixed-null LONG values at seventeen rows" should "keep the null pattern" in {
    agree(
      Vector(
        key(17),
        Column.nullableInt64(
          "v",
          Array.tabulate(17)(i => i.toLong * 3L - 20L),
          Array.tabulate(17)(i => i % 4 != 0),
        ),
      ),
      Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Int64)),
      Array
        .tabulate(17)(i =>
          if i % 4 == 0 then Vector(Cell.Int32(i), Cell.Null)
          else Vector(Cell.Int32(i), Cell.Int64(i.toLong * 3L - 20L)),
        )
        .toList,
      Array
        .tabulate(17)(i =>
          if i % 4 == 0 then s"Int32($i)|Null" else s"Int32($i)|Int64(${i.toLong * 3L - 20L})",
        )
        .toList,
    )
  }

  "uncompressed, Snappy and Zstd" should "all read back the same" in {
    val columns = Vector(key(5), Column.int64("v", Array(-5L, -3L, 0L, 2L, 1000000L)))
    val schema = Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Int64))
    val expected = List(
      Vector(Cell.Int32(0), Cell.Int64(-5L)),
      Vector(Cell.Int32(1), Cell.Int64(-3L)),
      Vector(Cell.Int32(2), Cell.Int64(0L)),
      Vector(Cell.Int32(3), Cell.Int64(2L)),
      Vector(Cell.Int32(4), Cell.Int64(1000000L)),
    )
    val expectedDuck = List(
      "Int32(0)|Int64(-5)",
      "Int32(1)|Int64(-3)",
      "Int32(2)|Int64(0)",
      "Int32(3)|Int64(2)",
      "Int32(4)|Int64(1000000)",
    )
    for compression <- Vector(
        ParquetCompression.Uncompressed,
        ParquetCompression.Snappy,
        ParquetCompression.Zstd,
      )
    do agree(columns, schema, expected, expectedDuck, compression)
  }

  "zero rows" should "be refused by name" in {
    val dir = Files.createTempDirectory("scarlet-parquet-1011-empty")
    val path = dir.resolve("empty.parquet")
    try
      val thrown = intercept[IllegalArgumentException] {
        ParquetWriter.write(Dataset.fromColumns(Vector(Column.int32("k", Array.empty))), path)
      }
      thrown.getMessage should include("cannot write an empty collection")
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)
  }
