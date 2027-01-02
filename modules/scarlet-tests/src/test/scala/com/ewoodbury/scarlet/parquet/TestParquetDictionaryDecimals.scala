package com.ewoodbury.scarlet.parquet

import java.io.ByteArrayOutputStream
import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{
  ParquetFormat,
  PlainCodecs,
  Rle,
  Thrift,
  ThriftStruct,
}

/**
 * The hand-built fixtures of the FIXED_LEN_BYTE_ARRAY dictionary path: DuckDB writes decimal
 * columns on INT32/INT64, so no DuckDB fixture exercises a FIXED dictionary — these files are
 * assembled page by page with the module's own ThriftStruct codec. They pin the happy path (nulls,
 * a negative value, cell-for-cell precision and scale), the unchanged PLAIN FIXED path, and the
 * malformed dictionary cases: a truncated page, an out-of-range index, and a non-decimal FIXED
 * leaf.
 */
class TestParquetDictionaryDecimals extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(ColumnField("amt", ColumnKind.Decimal(9, 2)))

  private def decimal(value: Long): Cell = Cell.Decimal(9, 2, value)

  "a hand-built dictionary-encoded FIXED decimal file" should "read cell for cell" in {
    withTempPath { path =>
      Files.write(path, dictionaryFile(Vector(150L, -250L, 0L, 300L)))
      ParquetReader.read(path, schema).collect().map(_.cells).toVector shouldBe Vector(
        Vector(decimal(150L)),
        Vector(decimal(-250L)),
        Vector(decimal(0L)),
        Vector(decimal(300L)),
      )
    }
  }

  it should "keep nulls in row order through definition levels" in {
    withTempPath { path =>
      Files.write(
        path,
        dictionaryFile(Vector(150L, -250L, 0L, 300L), nullRows = Vector(1, 3)),
      )
      val cells = ParquetReader.read(path, schema).collect().map(_.cells).toVector
      cells shouldBe Vector(
        Vector(decimal(150L)),
        Vector(Cell.Null),
        Vector(decimal(0L)),
        Vector(Cell.Null),
      )
    }
  }

  "a hand-built PLAIN FIXED decimal file" should "read unchanged" in {
    withTempPath { path =>
      Files.write(path, plainFixedFile(Vector(150L, -250L, 300L)))
      ParquetReader.read(path, schema).collect().map(_.cells).toVector shouldBe Vector(
        Vector(decimal(150L)),
        Vector(decimal(-250L)),
        Vector(decimal(300L)),
      )
    }
  }

  "a truncated dictionary page" should "fail with the column named" in {
    withTempPath { path =>
      // The dictionary header advertises one entry fewer than the body holds, so the dictionary
      // decode runs past the page it read.
      Files.write(path, dictionaryFile(Vector(150L, -250L, 0L, 300L), shortDictionary = true))
      val failure = intercept[IllegalArgumentException](ParquetReader.read(path, schema))
      failure.getMessage should include("column 'amt'")
      failure.getMessage should include("FIXED values")
    }
  }

  "an out-of-range dictionary index" should "fail with the column named" in {
    withTempPath { path =>
      Files.write(path, dictionaryFile(Vector(150L, -250L, 0L, 300L), index = 9))
      val failure = intercept[IllegalArgumentException](ParquetReader.read(path, schema))
      failure.getMessage should include("column 'amt'")
      failure.getMessage should include("dictionary index 9")
      failure.getMessage should include("4-entry dictionary")
    }
  }

  "a FIXED leaf without a decimal annotation" should "be refused by name" in {
    withTempPath { path =>
      Files.write(path, nonDecimalFixedFile())
      val failure = intercept[IllegalArgumentException](
        ParquetReader.read(path, Vector(ColumnField("amt", ColumnKind.Int32))),
      )
      failure.getMessage should include(
        "column 'amt' is FIXED_LEN_BYTE_ARRAY without a decimal annotation",
      )
    }
  }

  // ----- fixture construction -----

  /** One optional leaf holding `values` as FIXED(4) dictionary entries and one data page. */
  private def dictionaryFile(
      values: Vector[Long],
      nullRows: Vector[Int] = Vector.empty,
      indexes: Vector[Int] = Vector.empty,
      index: Int = -1,
      shortDictionary: Boolean = false,
  ): Array[Byte] =
    val dictionaryBody = fixedBytes(values)
    // A short dictionary page: the header advertises one entry fewer than the body holds, so
    // the dictionary decode runs past the page it read.
    val advertisedBody =
      if shortDictionary then dictionaryBody.length - 4 else dictionaryBody.length
    val dictionaryPage = dictionaryPageHeader(values.length, advertisedBody) ++ dictionaryBody
    val levels = Rle.encode(
      Array.tabulate(values.length)(row => if nullRows.contains(row) then 0 else 1),
      1,
    )
    // Dictionary indices are one per non-null value, in row order. The default gives each
    // non-null row its own entry; the out-of-range case repeats one index, which RLE collapses
    // into a single run.
    val nonNullRows = (0 until values.length).filterNot(nullRows.contains).toArray
    val perRow =
      if index >= 0 then Array.fill(nonNullRows.length)(index)
      else if indexes.nonEmpty then indexes.toArray
      else nonNullRows.map(_ % values.length)
    val indices = Rle.encode(perRow, Rle.widthFor(values.length))
    // The index section is prefixed by one byte holding the index bit width, then the
    // RLE/bit-packed hybrid runs. The definition-level section keeps its four-byte
    // little-endian length prefix.
    val dataBody =
      littleEndianLength(levels.length) ++ levels ++
        Array(Rle.widthFor(values.length).toByte) ++ indices
    val dataPage = dataPageHeader(values.length, dataBody.length) ++ dataBody
    val dataOffset = 4L + dictionaryPage.length
    val out = new ByteArrayOutputStream()
    out.write(Array[Byte]('P', 'A', 'R', '1'))
    out.write(dictionaryPage)
    out.write(dataPage)
    val footer = footerOf(values.length, dictionary = true, dataOffset = dataOffset)
    out.write(footer)
    out.write(littleEndianLength(footer.length))
    out.write(Array[Byte]('P', 'A', 'R', '1'))
    out.toByteArray

  /** One optional leaf holding `values` as PLAIN FIXED(4) data-page values, no dictionary. */
  private def plainFixedFile(values: Vector[Long]): Array[Byte] =
    val levels = Rle.encode(Array.fill(values.length)(1), 1)
    val dataBody =
      littleEndianLength(levels.length) ++ levels ++ fixedBytes(values)
    val dataPage =
      dataPageHeader(values.length, dataBody.length, encoding = ParquetFormat.Plain) ++ dataBody
    val out = new ByteArrayOutputStream()
    out.write(Array[Byte]('P', 'A', 'R', '1'))
    out.write(dataPage)
    val footer = footerOf(values.length, dictionary = false, dataOffset = 4L)
    out.write(footer)
    out.write(littleEndianLength(footer.length))
    out.write(Array[Byte]('P', 'A', 'R', '1'))
    out.toByteArray

  /** A FIXED leaf with no decimal annotation; the schema check refuses it by name. */
  private def nonDecimalFixedFile(): Array[Byte] =
    val out = new ByteArrayOutputStream()
    out.write(Array[Byte]('P', 'A', 'R', '1'))
    val footer = nonDecimalFooter()
    out.write(footer)
    out.write(littleEndianLength(footer.length))
    out.write(Array[Byte]('P', 'A', 'R', '1'))
    out.toByteArray

  private def fixedBytes(values: Vector[Long]): Array[Byte] =
    val out = new ByteArrayOutputStream()
    values.foreach(value => PlainCodecs.fixed(out, value, 4))
    out.toByteArray

  private def littleEndianLength(length: Int): Array[Byte] =
    Array(
      (length & 0xff).toByte,
      ((length >>> 8) & 0xff).toByte,
      ((length >>> 16) & 0xff).toByte,
      ((length >>> 24) & 0xff).toByte,
    )

  private def dictionaryPageHeader(numValues: Int, bodySize: Int): Array[Byte] =
    val header = ThriftStruct(new ByteArrayOutputStream())
    header.intField(1, ParquetFormat.DictionaryPage.toLong)
    header.intField(2, bodySize.toLong)
    header.intField(3, bodySize.toLong)
    header.structField(7) { dictionary =>
      dictionary.intField(1, numValues.toLong)
    }
    header.stop()
    header.bytes

  private def dataPageHeader(
      numValues: Int,
      bodySize: Int,
      encoding: Int = ParquetFormat.RleDictionary,
  ): Array[Byte] =
    val header = ThriftStruct(new ByteArrayOutputStream())
    header.intField(1, ParquetFormat.DataPage.toLong)
    header.intField(2, bodySize.toLong)
    header.intField(3, bodySize.toLong)
    header.structField(5) { data =>
      data.intField(1, numValues.toLong)
      data.intField(2, encoding.toLong)
    }
    header.stop()
    header.bytes

  /** The FileMetaData footer: one FIXED(4) decimal leaf and one row group with one chunk. */
  private def footerOf(numRows: Int, dictionary: Boolean, dataOffset: Long): Array[Byte] =
    val metaOut = ByteArrayOutputStream()
    val meta = ThriftStruct(metaOut)
    meta.intField(1, 1L) // version
    meta.listHeader(2, 2, Thrift.StructType)
    meta.listStruct { root =>
      root.textField(4, "schema")
      root.intField(5, 1L)
    }
    meta.listStruct { element =>
      element.intField(1, ParquetFormat.TypeFixed.toLong)
      element.intField(2, 4L) // type length
      element.intField(3, ParquetFormat.RepetitionOptional.toLong)
      element.textField(4, "amt")
      element.intField(6, ParquetFormat.ConvertedDecimal.toLong)
      element.intField(7, 2L) // scale
      element.intField(8, 9L) // precision
      element.unionField(10, ParquetFormat.LogicalDecimal) { decimalType =>
        decimalType.intField(1, 2L)
        decimalType.intField(2, 9L)
      }
    }
    meta.longField(3, numRows.toLong)
    meta.listHeader(4, 1, Thrift.StructType)
    meta.listStruct { rowGroup =>
      rowGroup.listHeader(1, 1, Thrift.StructType)
      rowGroup.listStruct { columnChunk =>
        columnChunk.longField(2, dataOffset) // file_offset
        columnChunk.structField(3) { metaData =>
          metaData.intField(1, ParquetFormat.TypeFixed.toLong)
          metaData.listHeader(2, 2, Thrift.I32)
          metaData.intElement(ParquetFormat.Plain.toLong)
          metaData.intElement(ParquetFormat.Rle.toLong)
          metaData.listHeader(3, 1, Thrift.Binary)
          metaData.stringElement("amt")
          metaData.intField(4, ParquetFormat.Uncompressed.toLong)
          metaData.longField(5, numRows.toLong)
          // total_compressed_size stays 0: the reader falls back to the file length.
          if dictionary then metaData.longField(11, 4L) // dictionary_page_offset
          metaData.longField(9, dataOffset)
        }
      }
      rowGroup.longField(3, numRows.toLong)
    }
    meta.textField(6, "scarlet-dictionary-test")
    meta.stop()
    meta.bytes

  /** The footer of a FIXED leaf without a decimal annotation. */
  private def nonDecimalFooter(): Array[Byte] =
    val metaOut = ByteArrayOutputStream()
    val meta = ThriftStruct(metaOut)
    meta.intField(1, 1L)
    meta.listHeader(2, 2, Thrift.StructType)
    meta.listStruct { root =>
      root.textField(4, "schema")
      root.intField(5, 1L)
    }
    meta.listStruct { element =>
      element.intField(1, ParquetFormat.TypeFixed.toLong)
      element.intField(2, 4L)
      element.intField(3, ParquetFormat.RepetitionRequired.toLong)
      element.textField(4, "amt")
    }
    meta.longField(3, 1L)
    // One row group holding the row, so the footer passes the row-count checks and the
    // refusal comes from the leaf itself, not from the footer shape.
    meta.listHeader(4, 1, Thrift.StructType)
    meta.listStruct { group =>
      group.longField(3, 1L)
    }
    meta.textField(6, "scarlet-dictionary-test")
    meta.stop()
    meta.bytes

  private def withTempPath(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-dict")
    val file = dir.resolve("data.parquet")
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

end TestParquetDictionaryDecimals
