package com.ewoodbury.scarlet.parquet

import java.io.{ByteArrayOutputStream, RandomAccessFile}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.sql.DriverManager
import java.util.zip.GZIPOutputStream

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.parquet.internal.*

/**
 * Data page version 2 (949): v2 pages written by a fixture builder over the module's own
 * Thrift/RLE/codec primitives (DuckDB 2.0.1 never emits DATA_PAGE_V2, even with PARQUET_VERSION
 * 'V2'), read back through the v1-shaped normalizer and compared with DuckDB's own read of the
 * same file. Covers PLAIN and dictionary pages, required and optional flat columns, compressed and
 * uncompressed values, nulls including all-null pages, empty pages, multi-page chunks, and a
 * malformed level length refused by name.
 */
class TestParquetV2Pages949 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("opt", ColumnKind.Int32),
    ColumnField("txt", ColumnKind.Utf8),
  )

  private val rows12: Vector[Vector[Cell]] = (0 until 12).map { i =>
    Vector(
      Cell.Int32(i),
      if i % 3 == 0 then Cell.Null else Cell.Int32(i * 10),
      if i % 4 == 0 then Cell.Null else Cell.Utf8(s"cat${i % 3}"),
    )
  }.toVector

  // ----- fixture builder -----

  private final case class V2PageSpec(
      numValues: Int,
      numNulls: Int,
      levels: Option[Array[Int]], // None for a required leaf
      values: Array[Byte],
      encoding: Int,
      compressValues: Boolean,
      lieDefLen: Int = 0,
  )

  private final case class ColumnSpec(
      name: String,
      physical: Int,
      optional: Boolean,
      utf8: Boolean,
      codec: Int,
      dictionary: Option[(Array[Byte], Int)],
      pages: Vector[V2PageSpec],
  )

  private def intPlain(values: Array[Int]): Array[Byte] =
    val out = ByteArrayOutputStream()
    PlainCodecs.int32(out, values)
    out.toByteArray

  private def textPlain(values: Array[String]): Array[Byte] =
    val out = ByteArrayOutputStream()
    PlainCodecs.byteArray(out, values.map(_.getBytes(StandardCharsets.UTF_8)))
    out.toByteArray

  private def dictIndices(indices: Array[Int]): Array[Byte] =
    val width =
      if indices.isEmpty then 0
      else 31 - Integer.numberOfLeadingZeros(indices.foldLeft(0)(math.max))
    val out = ByteArrayOutputStream()
    out.write(width)
    out.write(Rle.encode(indices, width))
    out.toByteArray

  private def gzipBytes(values: Array[Byte]): Array[Byte] =
    val out = ByteArrayOutputStream()
    val gzip = new GZIPOutputStream(out)
    try gzip.write(values)
    finally gzip.close()
    out.toByteArray

  private def v2PageHeader(
      numValues: Int,
      numNulls: Int,
      numRows: Int,
      encoding: Int,
      defLen: Int,
      repLen: Int,
      isCompressed: Boolean,
      uncompressedSize: Int,
      compressedSize: Int,
  ): Array[Byte] =
    val header = ThriftStruct(ByteArrayOutputStream())
    header.intField(1, ParquetFormat.DataPageV2.toLong)
    header.intField(2, uncompressedSize.toLong)
    header.intField(3, compressedSize.toLong)
    header.structField(8) { v2 =>
      v2.intField(1, numValues.toLong)
      v2.intField(2, numNulls.toLong)
      v2.intField(3, numRows.toLong)
      v2.intField(4, encoding.toLong)
      v2.intField(5, defLen.toLong)
      v2.intField(6, repLen.toLong)
      v2.boolField(7, isCompressed)
    }
    header.stop()
    header.bytes

  private def dictPageHeader(
      numValues: Int,
      uncompressedSize: Int,
      compressedSize: Int,
  ): Array[Byte] =
    val header = ThriftStruct(ByteArrayOutputStream())
    header.intField(1, ParquetFormat.DictionaryPage.toLong)
    header.intField(2, uncompressedSize.toLong)
    header.intField(3, compressedSize.toLong)
    header.structField(7) { dict =>
      dict.intField(1, numValues.toLong)
      dict.intField(2, ParquetFormat.Plain.toLong)
    }
    header.stop()
    header.bytes

  /**
   * Writes one chunk's pages; returns (dataPageOffset, dictionaryPageOffset, totals, numValues).
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def writeChunk(
      file: ByteArrayOutputStream,
      spec: ColumnSpec,
  ): (Long, Option[Long], Long, Long, Long) =
    var compressedTotal = 0L
    var uncompressedTotal = 0L
    var chunkValues = 0L
    var dictionaryOffset = Option.empty[Long]
    spec.dictionary.foreach { case (plain, entries) =>
      val packed = ParquetCompressionCodecs.compress(spec.codec, plain, spec.name)
      val header = dictPageHeader(entries, plain.length, packed.length)
      dictionaryOffset = Some(file.size().toLong)
      file.write(header)
      file.write(packed)
      compressedTotal += header.length + packed.length
      uncompressedTotal += header.length + plain.length
    }
    val dataPageOffset = file.size().toLong
    spec.pages.foreach { page =>
      val repBytes = Rle.encode(Array.fill(page.numValues)(0), 0)
      val defBytes =
        page.levels.map(levels => Rle.encode(levels, 1)).getOrElse(Array.emptyByteArray)
      val packed =
        if page.compressValues && spec.codec != ParquetFormat.Uncompressed then
          if spec.codec == ParquetFormat.Gzip then gzipBytes(page.values)
          else ParquetCompressionCodecs.compress(spec.codec, page.values, spec.name)
        else page.values
      val isCompressed = page.compressValues && spec.codec != ParquetFormat.Uncompressed
      val header = v2PageHeader(
        page.numValues,
        page.numNulls,
        page.numValues,
        page.encoding,
        defBytes.length + page.lieDefLen,
        repBytes.length,
        isCompressed,
        repBytes.length + defBytes.length + page.values.length,
        repBytes.length + defBytes.length + packed.length,
      )
      file.write(header)
      file.write(repBytes)
      file.write(defBytes)
      file.write(packed)
      compressedTotal += header.length + repBytes.length + defBytes.length + packed.length
      uncompressedTotal += header.length + repBytes.length + defBytes.length + page.values.length
      chunkValues += page.numValues
    }
    (dataPageOffset, dictionaryOffset, compressedTotal, uncompressedTotal, chunkValues)

  private def writeV2File(path: Path, numRows: Long, columns: Vector[ColumnSpec]): Unit =
    val file = ByteArrayOutputStream()
    file.write(Array[Byte]('P', 'A', 'R', '1'))
    val written = columns.map(spec => writeChunk(file, spec))
    val footer = footerOf(numRows, columns, written)
    file.write(footer)
    PlainCodecs.writeLittleEndianInt(file, footer.length)
    file.write(Array[Byte]('P', 'A', 'R', '1'))
    val _ = Files.write(path, file.toByteArray)

  private def footerOf(
      numRows: Long,
      columns: Vector[ColumnSpec],
      written: Vector[(Long, Option[Long], Long, Long, Long)],
  ): Array[Byte] =
    val metaOut = ByteArrayOutputStream()
    val meta = ThriftStruct(metaOut)
    meta.intField(1, 1L)
    meta.listHeader(2, columns.length + 1, Thrift.StructType)
    meta.listStruct { root =>
      root.textField(4, "schema")
      root.intField(5, columns.length.toLong)
    }
    columns.foreach { spec =>
      meta.listStruct { element =>
        element.intField(1, spec.physical.toLong)
        element.intField(
          3,
          (if spec.optional then ParquetFormat.RepetitionOptional
           else ParquetFormat.RepetitionRequired).toLong,
        )
        element.textField(4, spec.name)
        if spec.utf8 then
          element.intField(6, ParquetFormat.ConvertedUtf8.toLong)
          element.unionField(10, ParquetFormat.LogicalString)(_ => ())
      }
    }
    meta.longField(3, numRows)
    meta.listHeader(4, 1, Thrift.StructType)
    val totalBytes = written.map(_._3).sum
    meta.listStruct { rowGroup =>
      rowGroup.listHeader(1, columns.length, Thrift.StructType)
      columns.zip(written).foreach { case (spec, (dataOffset, dictOffset, comp, uncomp, values)) =>
        rowGroup.listStruct { columnChunk =>
          columnChunk.longField(2, dataOffset)
          columnChunk.structField(3) { metaData =>
            metaData.intField(1, spec.physical.toLong)
            val encodings = if spec.dictionary.isDefined then 3 else 2
            metaData.listHeader(2, encodings, Thrift.I32)
            metaData.intElement(ParquetFormat.Plain.toLong)
            metaData.intElement(ParquetFormat.Rle.toLong)
            if spec.dictionary.isDefined then
              metaData.intElement(ParquetFormat.RleDictionary.toLong)
            metaData.listHeader(3, 1, Thrift.Binary)
            metaData.stringElement(spec.name)
            metaData.intField(4, spec.codec.toLong)
            metaData.longField(5, values)
            metaData.longField(6, uncomp)
            metaData.longField(7, comp)
            metaData.longField(9, dataOffset)
            dictOffset.foreach(offset => metaData.longField(11, offset))
          }
        }
      }
      rowGroup.longField(2, totalBytes)
      rowGroup.longField(3, numRows)
    }
    meta.textField(6, "scarlet-parquet-v2-test")
    meta.stop()
    meta.bytes

  // ----- three-column plain fixtures -----

  private def plainColumns(
      codec: Int,
      compressValues: Boolean,
      slices: Vector[Vector[Int]],
  ): Vector[ColumnSpec] =
    val idPages = slices.map { slice =>
      V2PageSpec(
        slice.length,
        0,
        None,
        intPlain(slice.toArray),
        ParquetFormat.Plain,
        compressValues,
      )
    }
    val optPages = slices.map { slice =>
      val levels = slice.map(i => if i % 3 == 0 then 0 else 1).toArray
      V2PageSpec(
        slice.length,
        slice.count(_ % 3 == 0),
        Some(levels),
        intPlain(slice.filter(_ % 3 != 0).map(_ * 10).toArray),
        ParquetFormat.Plain,
        compressValues,
      )
    }
    val txtPages = slices.map { slice =>
      val levels = slice.map(i => if i % 4 == 0 then 0 else 1).toArray
      V2PageSpec(
        slice.length,
        slice.count(_ % 4 == 0),
        Some(levels),
        textPlain(slice.filter(_ % 4 != 0).map(i => s"cat${i % 3}").toArray),
        ParquetFormat.Plain,
        compressValues,
      )
    }
    Vector(
      ColumnSpec(
        "id",
        ParquetFormat.TypeInt32,
        optional = false,
        utf8 = false,
        codec,
        None,
        idPages,
      ),
      ColumnSpec(
        "opt",
        ParquetFormat.TypeInt32,
        optional = true,
        utf8 = false,
        codec,
        None,
        optPages,
      ),
      ColumnSpec(
        "txt",
        ParquetFormat.TypeByteArray,
        optional = true,
        utf8 = true,
        codec,
        None,
        txtPages,
      ),
    )

  private def writePlain(
      path: Path,
      codec: Int,
      compressValues: Boolean,
      slices: Vector[Vector[Int]] = Vector((0 until 12).toVector),
  ): Unit =
    writeV2File(path, slices.map(_.length).sum.toLong, plainColumns(codec, compressValues, slices))

  // ----- assertions -----

  private def cellsOf(collection: Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def pageTypes(path: Path): Vector[Int] =
    val file = new RandomAccessFile(path.toFile, "r")
    try
      val meta = ParquetMeta.readFooter(file)
      meta.rowGroups.flatMap { group =>
        group.chunks.flatMap { chunk =>
          val start = chunk.dictionaryPageOffset.getOrElse(chunk.dataPageOffset)
          val end = start + chunk.totalCompressedSize
          def walk(offset: Long): Vector[Int] =
            if offset >= end then Vector.empty[Int]
            else
              file.seek(offset)
              val window = new Array[Byte](4096)
              val _ = file.read(window)
              val header = ParquetMeta.parsePageHeader(ThriftReader(window))
              header.pageType +: walk(offset + header.headerBytes + header.compressedSize)
          walk(start)
        }
      }
    finally file.close()

  private def duckRows(path: Path): Vector[Vector[Option[String]]] =
    queryRows(
      s"SELECT CAST(id AS VARCHAR), CAST(opt AS VARCHAR), txt FROM '${path.toString}' ORDER BY id",
    )

  private def expectedStrings(rows: Vector[Vector[Cell]]): Vector[Vector[Option[String]]] =
    rows.map { row =>
      row.map {
        case Cell.Null => None
        case Cell.Int32(value) => Some(value.toString)
        case Cell.Utf8(value) => Some(value)
        case other => fail(s"unexpected cell $other")
      }
    }

  private def checkFile(path: Path, expected: Vector[Vector[Cell]]): Unit =
    pageTypes(path).contains(ParquetFormat.DataPageV2) shouldBe true
    cellsOf(ParquetReader.read(path, schema)) shouldBe expected
    duckRows(path) shouldBe expectedStrings(expected)

  private def withTempDir(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-v2")
    try body(dir)
    finally
      dir.toFile.listFiles().foreach { file =>
        val _ = file.delete()
      }
      val _ = dir.toFile.delete()

  private def queryRows(sql: String): Vector[Vector[Option[String]]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      val result = statement.executeQuery(sql)
      try
        val columns = result.getMetaData.getColumnCount
        def readRow: Vector[Option[String]] =
          Vector.tabulate(columns)(index => Option(result.getString(index + 1)))
        def loop(acc: Vector[Vector[Option[String]]]): Vector[Vector[Option[String]]] =
          if result.next() then loop(acc :+ readRow) else acc
        loop(Vector.empty)
      finally
        result.close()
        statement.close()
    finally connection.close()

  // ----- tests -----

  "uncompressed PLAIN v2 pages" should "read required and optional columns with nulls" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-plain-uncompressed.parquet")
      writePlain(path, ParquetFormat.Uncompressed, compressValues = false)
      checkFile(path, rows12)
    }
  }

  "SNAPPY-compressed PLAIN v2 pages" should "decompress only the values" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-plain-snappy.parquet")
      writePlain(path, ParquetFormat.Snappy, compressValues = true)
      checkFile(path, rows12)
    }
  }

  "SNAPPY-coded v2 pages with is_compressed false" should "read the raw value bytes" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-plain-snappy-raw.parquet")
      writePlain(path, ParquetFormat.Snappy, compressValues = false)
      checkFile(path, rows12)
    }
  }

  "ZSTD-compressed PLAIN v2 pages" should "decompress only the values" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-plain-zstd.parquet")
      writePlain(path, ParquetFormat.Zstd, compressValues = true)
      checkFile(path, rows12)
    }
  }

  "GZIP-compressed PLAIN v2 pages" should "decompress only the values" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-plain-gzip.parquet")
      writePlain(path, ParquetFormat.Gzip, compressValues = true)
      checkFile(path, rows12)
    }
  }

  "multi-page v2 chunks" should "advance past each page's level bytes" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-plain-multipage.parquet")
      writePlain(
        path,
        ParquetFormat.Snappy,
        compressValues = true,
        Vector((0 until 5).toVector, (5 until 12).toVector),
      )
      checkFile(path, rows12)
    }
  }

  // DuckDB 2.0.1 cannot read dictionary-encoded DATA_PAGE_V2 pages (it never writes them; its
  // reader rejects the indices with "Payload value bigger than allowed", for either
  // RLE_DICTIONARY or PLAIN_DICTIONARY, compressed or not), so this case is checked on the
  // Scarlet read and batches paths against the builder's known rows.
  "dictionary-encoded v2 pages" should "decode RLE_DICTIONARY indices with nulls" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-dict.parquet")
      val count = 2000
      val kLevels = Array.tabulate(count)(_ => 1)
      val kIndices = Array.tabulate(count)(i => i % 7)
      val sLevels = Array.tabulate(count)(i => if i % 5 == 0 then 0 else 1)
      val sIndices = Array.tabulate(count)(i => if i % 5 == 0 then -1 else i % 3).filter(_ >= 0)
      val kPage = V2PageSpec(
        count,
        0,
        Some(kLevels),
        dictIndices(kIndices),
        ParquetFormat.RleDictionary,
        compressValues = true,
      )
      val sPage = V2PageSpec(
        count,
        sLevels.count(_ == 0),
        Some(sLevels),
        dictIndices(sIndices),
        ParquetFormat.RleDictionary,
        compressValues = true,
      )
      writeV2File(
        path,
        count.toLong,
        Vector(
          ColumnSpec(
            "k",
            ParquetFormat.TypeInt32,
            optional = true,
            utf8 = false,
            ParquetFormat.Snappy,
            Some((intPlain((0 until 7).toArray), 7)),
            Vector(kPage),
          ),
          ColumnSpec(
            "s",
            ParquetFormat.TypeByteArray,
            optional = true,
            utf8 = true,
            ParquetFormat.Snappy,
            Some((textPlain(Array("cat0", "cat1", "cat2")), 3)),
            Vector(sPage),
          ),
        ),
      )
      pageTypes(path).contains(ParquetFormat.DataPageV2) shouldBe true
      val dictSchema =
        Vector(ColumnField("k", ColumnKind.Int32), ColumnField("s", ColumnKind.Utf8))
      val rows = cellsOf(ParquetReader.read(path, dictSchema))
      rows.length shouldBe count
      rows.headOption shouldBe Some(Vector(Cell.Int32(0), Cell.Null))
      rows.drop(1).headOption shouldBe Some(Vector(Cell.Int32(1), Cell.Utf8("cat1")))
      rows.drop(5).headOption shouldBe Some(Vector(Cell.Int32(5), Cell.Null))
      rows.lastOption shouldBe Some(
        Vector(Cell.Int32((count - 1) % 7), Cell.Utf8(s"cat${(count - 1) % 3}")),
      )
      val iterator = ParquetReader.batches(path, dictSchema)
      try
        val batchRows = iterator.toList.flatMap(batch => cellsOf(Dataset.fromColumns(batch)))
        batchRows.length shouldBe count
        batchRows.take(6) shouldBe rows.take(6)
      finally iterator.close()
    }
  }

  "an all-null optional v2 page" should "read as nulls with no value bytes" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-all-null.parquet")
      writeV2File(
        path,
        8L,
        Vector(
          ColumnSpec(
            "opt",
            ParquetFormat.TypeInt32,
            optional = true,
            utf8 = false,
            ParquetFormat.Snappy,
            None,
            Vector(
              V2PageSpec(
                8,
                8,
                Some(Array.fill(8)(0)),
                Array.emptyByteArray,
                ParquetFormat.Plain,
                compressValues = true,
              ),
            ),
          ),
        ),
      )
      pageTypes(path) shouldBe Vector(ParquetFormat.DataPageV2)
      cellsOf(ParquetReader.read(path, Vector(ColumnField("opt", ColumnKind.Int32)))) shouldBe
        Vector.fill(8)(Vector(Cell.Null))
    }
  }

  "an empty v2 page" should "read as zero rows" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-empty.parquet")
      writeV2File(
        path,
        0L,
        Vector(
          ColumnSpec(
            "id",
            ParquetFormat.TypeInt32,
            optional = false,
            utf8 = false,
            ParquetFormat.Uncompressed,
            None,
            Vector(
              V2PageSpec(
                0,
                0,
                None,
                Array.emptyByteArray,
                ParquetFormat.Plain,
                compressValues = false,
              ),
            ),
          ),
          ColumnSpec(
            "opt",
            ParquetFormat.TypeInt32,
            optional = true,
            utf8 = false,
            ParquetFormat.Uncompressed,
            None,
            Vector(
              V2PageSpec(
                0,
                0,
                Some(Array.emptyIntArray),
                Array.emptyByteArray,
                ParquetFormat.Plain,
                compressValues = false,
              ),
            ),
          ),
        ),
      )
      pageTypes(path) shouldBe Vector(ParquetFormat.DataPageV2, ParquetFormat.DataPageV2)
      cellsOf(
        ParquetReader.read(
          path,
          Vector(ColumnField("id", ColumnKind.Int32), ColumnField("opt", ColumnKind.Int32)),
        ),
      ) shouldBe Vector.empty[Vector[Cell]]
    }
  }

  "a v2 page whose level lengths exceed its uncompressed size" should "refuse by name" in {
    withTempDir { dir =>
      val path = dir.resolve("v2-bad-levels.parquet")
      writeV2File(
        path,
        4L,
        Vector(
          ColumnSpec(
            "opt",
            ParquetFormat.TypeInt32,
            optional = true,
            utf8 = false,
            ParquetFormat.Uncompressed,
            None,
            Vector(
              V2PageSpec(
                4,
                1,
                Some(Array(1, 0, 1, 1)),
                intPlain(Array(7, 8, 9)),
                ParquetFormat.Plain,
                compressValues = false,
                lieDefLen = 100,
              ),
            ),
          ),
        ),
      )
      val failure = intercept[IllegalArgumentException] {
        cellsOf(ParquetReader.read(path, Vector(ColumnField("opt", ColumnKind.Int32))))
      }
      failure.getMessage should include("level lengths exceed")
    }
  }

end TestParquetV2Pages949
