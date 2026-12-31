package com.ewoodbury.scarlet.parquet

import java.io.ByteArrayOutputStream
import java.nio.file.{Files as NioFiles, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{BinaryBytes, Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Assignment 1251: an empty `DatasetPlans.ofColumns` dataset whose schema is on its plan writes a
 * valid Parquet file with zero row groups, instead of being refused because the writer derived the
 * schema from the first row. Scarlet and DuckDB read the file back with the same names and types
 * and zero rows. A dataset with no known schema is still refused, and a Time column is still
 * refused by name.
 */
final class TestParquetWriterEmpty1251 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema: Vector[ColumnField] = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("s", ColumnKind.Utf8),
    ColumnField("d", ColumnKind.Date),
  )

  private val emptyIds: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.empty[Int]),
      WideInput.strings("s", Array.empty[String]),
      WideInput.dates("d", Array.empty[Int]),
    ),
    1,
  )

  private val allKindsSchema: Vector[ColumnField] = Vector(
    ColumnField("i32", ColumnKind.Int32),
    ColumnField("i64", ColumnKind.Int64),
    ColumnField("f64", ColumnKind.Float64),
    ColumnField("b", ColumnKind.Bool),
    ColumnField("s", ColumnKind.Utf8),
    ColumnField("d", ColumnKind.Date),
    ColumnField("ts", ColumnKind.Timestamp),
    ColumnField("bin", ColumnKind.Binary),
    ColumnField("u", ColumnKind.Uuid),
    ColumnField("dec", ColumnKind.Decimal(10, 2)),
  )

  private val emptyAllKinds: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("i32", Array.empty[Int]),
      WideInput.longs("i64", Array.empty[Long]),
      WideInput.doubles("f64", Array.empty[Double]),
      WideInput.bools("b", Array.empty[Boolean]),
      WideInput.strings("s", Array.empty[String]),
      WideInput.dates("d", Array.empty[Int]),
      WideInput.timestamps("ts", Array.empty[Long]),
      WideInput.binaries("bin", Array.empty[BinaryBytes]),
      WideInput.uuids("u", Array.empty[Long], Array.empty[Long]),
      WideInput.decimals("dec", 10, 2, Array.empty[Long]),
    ),
    1,
  )

  private def populated: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3)),
      WideInput.strings("s", Array("a", "b", "c")),
      WideInput.dates("d", Array(19723, 19724, 19725)),
    ),
    1,
  )

  private def duckDescribe(path: Path): List[(String, String)] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val rs = statement.executeQuery(s"DESCRIBE SELECT * FROM read_parquet('$path')")
        try
          def loop(acc: List[(String, String)]): List[(String, String)] =
            if rs.next() then loop((rs.getString(1), rs.getString(2)) :: acc)
            else acc.reverse
          loop(List.empty)
        finally rs.close()
      finally statement.close()
    finally connection.close()

  private def duckCount(path: Path): Int =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val rs = statement.executeQuery(s"SELECT count(*) FROM read_parquet('$path')")
        try
          val seen = rs.next()
          assert(seen, "count query returned no row")
          rs.getInt(1)
        finally rs.close()
      finally statement.close()
    finally connection.close()

  private def withPath[A](name: String)(f: Path => A): A =
    val dir = NioFiles.createTempDirectory(name)
    val path = dir.resolve("empty.parquet")
    try f(path)
    finally
      NioFiles.deleteIfExists(path)
      NioFiles.deleteIfExists(dir)

  "an empty dataset with a known schema" should "write a valid zero-row file" in {
    withPath("scarlet-parquet-1251") { path =>
      ParquetWriter.write(emptyIds, path)
      ParquetReader.read(path, schema).collect().toList shouldBe List.empty[Vector[Cell]]
      duckCount(path) shouldBe 0
      duckDescribe(path) shouldBe List(
        ("id", "INTEGER"),
        ("s", "VARCHAR"),
        ("d", "DATE"),
      )
    }
  }

  "an empty dataset with every supported kind" should "write a valid zero-row file" in {
    withPath("scarlet-parquet-1251-all") { path =>
      ParquetWriter.write(emptyAllKinds, path)
      ParquetReader.read(path, allKindsSchema).collect().toList shouldBe List.empty[Vector[Cell]]
      duckCount(path) shouldBe 0
      duckDescribe(path).map(_._1) shouldBe allKindsSchema.map(_.name).toList
    }
  }

  "an empty write to an OutputStream" should "carry the schema and no rows" in {
    val out = new ByteArrayOutputStream()
    ParquetWriter.write(emptyIds, out, 65536)
    val bytes = out.toByteArray
    new String(bytes.take(4), java.nio.charset.StandardCharsets.US_ASCII) shouldBe "PAR1"
    new String(bytes.takeRight(4), java.nio.charset.StandardCharsets.US_ASCII) shouldBe "PAR1"
    withPath("scarlet-parquet-1251-stream") { path =>
      NioFiles.write(path, bytes)
      ParquetReader.read(path, schema).collect().toList shouldBe List.empty[Vector[Cell]]
      duckCount(path) shouldBe 0
    }
  }

  "a non-empty dataset filtered down to zero rows" should "write a valid zero-row file" in {
    withPath("scarlet-parquet-1251-filtered") { path =>
      ParquetWriter.write(populated.filter(_ => false), path)
      ParquetReader.read(path, schema).collect().toList shouldBe List.empty[Vector[Cell]]
      duckCount(path) shouldBe 0
    }
  }

  "a dataset filtered down to zero rows" should "write a TIME schema with zero rows" in {
    val withTime: Dataset[Row] = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1)),
        WideInput.ofCells(
          ColumnField("tm", ColumnKind.Time),
          Vector(Cell.Time(36000000000L)),
        ),
      ),
      1,
    )
    withPath("scarlet-parquet-1251-time") { path =>
      ParquetWriter.write(withTime.filter(_ => false), path)
      ParquetReader
        .read(
          path,
          Vector(ColumnField("id", ColumnKind.Int32), ColumnField("tm", ColumnKind.Time)),
        )
        .collect()
        .toList shouldBe List.empty[Vector[Cell]]
      duckDescribe(path).map(_._2) shouldBe List("INTEGER", "TIME")
    }
  }

  "an empty dataset with a known schema" should "write a valid zero-row file under every compression" in {
    for compression <- Vector(
        ParquetCompression.Uncompressed,
        ParquetCompression.Snappy,
        ParquetCompression.Zstd,
      )
    do
      withPath(s"scarlet-parquet-1251-$compression") { path =>
        ParquetWriter.write(emptyIds, path, compression = compression)
        ParquetReader.read(path, schema).collect().toList shouldBe List.empty[Vector[Cell]]
        duckCount(path) shouldBe 0
        duckDescribe(path) shouldBe List(
          ("id", "INTEGER"),
          ("s", "VARCHAR"),
          ("d", "DATE"),
        )
      }
  }

  "an empty dataset with no known schema" should "stay refused by name" in {
    val unknown: Dataset[Row] = Dataset.from(Vector.empty[Row])
    val failure = intercept[IllegalArgumentException](
      ParquetWriter.write(unknown, NioFiles.createTempFile("1251-unknown", ".parquet")),
    )
    failure.getMessage should include("cannot write an empty collection")
  }

end TestParquetWriterEmpty1251
