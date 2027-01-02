package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Paths}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Files written by pyarrow with `write_page_checksum=True`: the page CRC is over the stored page
 * (compressed bytes, levels included, without the header). Every checked file reads intact and
 * refuses when one stored byte is changed.
 */
final class TestParquetPageChecksum2196
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("s", ColumnKind.Utf8),
  )

  private val expected: Vector[Vector[Cell]] =
    (0 until 64).map { i =>
      val text = if i % 5 == 0 then Cell.Null else Cell.Utf8(s"s$i")
      Vector(Cell.Int32(i), text)
    }.toVector

  /** Each fixture and a stored byte in its first checked page. */
  private val files: Vector[(String, Int)] = Vector(
    ("checksum-v1-none-dict.parquet", 290),
    ("checksum-v1-none-plain.parquet", 13),
    ("checksum-v1-snappy-dict.parquet", 292),
    ("checksum-v1-snappy-plain.parquet", 13),
    ("checksum-v1-gzip-dict.parquet", 149),
    ("checksum-v1-gzip-plain.parquet", 10),
    ("checksum-v1-zstd-dict.parquet", 147),
    ("checksum-v1-zstd-plain.parquet", 13),
    ("checksum-v2-none-dict.parquet", 290),
    ("checksum-v2-none-plain.parquet", 13),
    ("checksum-v2-snappy-dict.parquet", 294),
    ("checksum-v2-snappy-plain.parquet", 13),
    ("checksum-v2-gzip-dict.parquet", 151),
    ("checksum-v2-gzip-plain.parquet", 10),
    ("checksum-v2-zstd-dict.parquet", 146),
    ("checksum-v2-zstd-plain.parquet", 10),
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private def fixture(name: String): Array[Byte] =
    val url = getClass.getResource(s"/parquet/checksum/$name")
    require(url != null, s"missing fixture $name")
    Files.readAllBytes(Paths.get(url.toURI))

  private def withBytes[A](bytes: Array[Byte])(body: java.nio.file.Path => A): A =
    val path = Files.createTempFile("scarlet-checksum-2196-", ".parquet")
    try
      Files.write(path, bytes)
      body(path)
    finally
      val _ = Files.deleteIfExists(path)

  "checksummed pages" should "read intact files from every codec, version and dictionary mode" in {
    for (name, _) <- files do
      withBytes(fixture(name)) { path =>
        val got = ParquetReader.read(path, schema).collect().toVector.map(_.cells)
        got shouldBe expected
      }
  }

  it should "refuse one changed stored byte with a page CRC error" in {
    for (name, offset) <- files do
      val bytes = fixture(name)
      val damaged = bytes.clone()
      damaged(offset) = (damaged(offset) ^ 0x3c).toByte
      withBytes(damaged) { path =>
        withClue(s"$name offset $offset: ") {
          val error = intercept[ScarletUserFailure] {
            val _ = ParquetReader.read(path, schema).collect()
          }
          error.getMessage should include("page CRC")
        }
      }
  }
