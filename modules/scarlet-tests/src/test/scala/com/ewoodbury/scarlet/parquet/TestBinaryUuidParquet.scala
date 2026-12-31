package com.ewoodbury.scarlet.parquet

import java.io.{ByteArrayOutputStream, RandomAccessFile}
import java.nio.file.Files

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{UuidRule, WideInput}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.*

/**
 * BINARY and UUID through Parquet: bare BYTE_ARRAY is Binary, FIXED_LEN_BYTE_ARRAY(16) without an
 * annotation is Uuid (big-endian first eight bytes msb, last eight lsb), other FIXED lengths stay
 * refused, and round-trips keep nulls and empty byte arrays across row groups and projection.
 */
class TestBinaryUuidParquet extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("b", ColumnKind.Binary),
    ColumnField("u", ColumnKind.Uuid),
  )

  private val bytesA = BinaryBytes(Array[Byte](1, 2, 3))
  private val bytesB = BinaryBytes(Array[Byte](-1, 0, 127, -128))
  private val emptyBytes = BinaryBytes.empty
  private val u1 = UuidRule.parse("00000000-0000-0000-0000-000000000001")
  private val u2 = UuidRule.parse("123e4567-e89b-12d3-a456-426614174000")
  private val u3 = UuidRule.parse("ffffffff-ffff-ffff-ffff-ffffffffffff")

  private val table = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5)),
      WideInput.nullableBinaries(
        "b",
        Array(bytesA, emptyBytes, emptyBytes, bytesB, BinaryBytes.empty),
        Array(true, true, false, true, true),
      ),
      WideInput.nullableUuids(
        "u",
        Array(u1._1, u2._1, 0L, u3._1, u2._1),
        Array(u1._2, u2._2, 0L, u3._2, u2._2),
        Array(true, true, false, true, true),
      ),
    ),
    2,
  )

  private val expected = Vector(
    Vector(Cell.Int32(1), Cell.Binary(bytesA), Cell.Uuid(u1._1, u1._2)),
    Vector(Cell.Int32(2), Cell.Binary(emptyBytes), Cell.Uuid(u2._1, u2._2)),
    Vector(Cell.Int32(3), Cell.Null, Cell.Null),
    Vector(Cell.Int32(4), Cell.Binary(bytesB), Cell.Uuid(u3._1, u3._2)),
    Vector(Cell.Int32(5), Cell.Binary(emptyBytes), Cell.Uuid(u2._1, u2._2)),
  )

  "Parquet" should "round-trip binary and uuid columns with nulls and emptyBytes bytes" in {
    val path = Files.createTempFile("scarlet-binary-uuid-parquet", ".parquet")
    try
      ParquetWriter.write(table, path, rowGroupRows = 2)
      ParquetReader.read(path, schema).collect().map(_.cells).toVector shouldBe expected
      ParquetReaderInternal
        .readPartitioned(path, schema, 2)
        .collect()
        .map(_.cells)
        .toVector shouldBe expected
      val projected =
        ParquetReader.read(path, schema, projection = Some(Vector("u", "id")))
      projected.collect().map(_.cells).toVector shouldBe expected.map {
        case Vector(id, _, uuid) => Vector(uuid, id)
        case other => fail(s"expected three cells, found $other")
      }
    finally Files.deleteIfExists(path)
  }

  it should "refuse a file whose declared kind differs and name Binary and Uuid" in {
    val path = Files.createTempFile("scarlet-binary-uuid-parquet", ".parquet")
    try
      ParquetWriter.write(table, path, rowGroupRows = 3)
      val wrongBinary = the[IllegalArgumentException] thrownBy {
        val _ = ParquetReader.read(
          path,
          Vector(
            ColumnField("id", ColumnKind.Int32),
            ColumnField("b", ColumnKind.Utf8),
            ColumnField("u", ColumnKind.Uuid),
          ),
        )
      }
      wrongBinary.getMessage should include(
        "column 'b' is Binary in the file, the schema expects Utf8",
      )
      val wrongUuid = the[IllegalArgumentException] thrownBy {
        val _ = ParquetReader.read(
          path,
          Vector(
            ColumnField("id", ColumnKind.Int32),
            ColumnField("b", ColumnKind.Binary),
            ColumnField("u", ColumnKind.Utf8),
          ),
        )
      }
      wrongUuid.getMessage should include(
        "column 'u' is Uuid in the file, the schema expects Utf8",
      )
    finally Files.deleteIfExists(path)
  }

  it should "read an unannotated FIXED(16) UUID file and write the logical UUID annotation" in {
    val path = Files.createTempFile("scarlet-binary-uuid-parquet", ".parquet")
    val bare = Files.createTempFile("scarlet-binary-uuid-bare", ".parquet")
    try
      ParquetWriter.write(table, path, rowGroupRows = 2)
      val file = new RandomAccessFile(path.toFile, "r")
      try
        val meta = ParquetMeta.readFooter(file)
        val uuidLeaf = meta.leaves.find(_.name == "u").getOrElse(fail("missing uuid leaf"))
        uuidLeaf.logical shouldBe Some(ParquetFormat.LogicalUuid)
        uuidLeaf.kind shouldBe ColumnKind.Uuid
      finally file.close()
      val msbs = Array(u1._1, u2._1, u3._1)
      val lssbs = Array(u1._2, u2._2, u3._2)
      val _ = Files.write(bare, unannotatedUuidFile(msbs, lssbs))
      val uuidSchema = Vector(ColumnField("u", ColumnKind.Uuid))
      val read = ParquetReader.read(bare, uuidSchema).collect().map(_.cells).toVector
      read shouldBe Vector(
        Vector(Cell.Uuid(u1._1, u1._2)),
        Vector(Cell.Uuid(u2._1, u2._2)),
        Vector(Cell.Uuid(u3._1, u3._2)),
      )
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(bare)
  }

  private def unannotatedUuidFile(msbs: Array[Long], lssbs: Array[Long]): Array[Byte] =
    val levels = Rle.encode(Array.fill(msbs.length)(1), 1)
    val values = ByteArrayOutputStream()
    msbs.indices.foreach { index =>
      PlainCodecs.fixed(values, msbs(index), 8)
      PlainCodecs.fixed(values, lssbs(index), 8)
    }
    val body = littleEndianLength(levels.length) ++ levels ++ values.toByteArray
    val header = ThriftStruct(ByteArrayOutputStream())
    header.intField(1, ParquetFormat.DataPage.toLong)
    header.intField(2, body.length.toLong)
    header.intField(3, body.length.toLong)
    header.structField(5) { data =>
      data.intField(1, msbs.length.toLong)
      data.intField(2, ParquetFormat.Plain.toLong)
      data.intField(3, ParquetFormat.Rle.toLong)
      data.intField(4, ParquetFormat.Rle.toLong)
    }
    header.stop()
    val headerBytes = header.bytes
    val page = headerBytes ++ body
    val footer = ThriftStruct(ByteArrayOutputStream())
    footer.intField(1, 1L)
    footer.listHeader(2, 2, Thrift.StructType)
    footer.listStruct { root =>
      root.textField(4, "schema")
      root.intField(5, 1L)
    }
    footer.listStruct { element =>
      element.intField(1, ParquetFormat.TypeFixed.toLong)
      element.intField(2, 16L)
      element.intField(3, ParquetFormat.RepetitionOptional.toLong)
      element.textField(4, "u")
    }
    footer.longField(3, msbs.length.toLong)
    footer.listHeader(4, 1, Thrift.StructType)
    footer.listStruct { rowGroup =>
      rowGroup.listHeader(1, 1, Thrift.StructType)
      rowGroup.listStruct { columnChunk =>
        columnChunk.longField(2, 4L)
        columnChunk.structField(3) { metaData =>
          metaData.intField(1, ParquetFormat.TypeFixed.toLong)
          metaData.listHeader(2, 2, Thrift.I32)
          metaData.intElement(ParquetFormat.Plain.toLong)
          metaData.intElement(ParquetFormat.Rle.toLong)
          metaData.listHeader(3, 1, Thrift.Binary)
          metaData.stringElement("u")
          metaData.intField(4, ParquetFormat.Uncompressed.toLong)
          metaData.longField(5, msbs.length.toLong)
          metaData.longField(6, (headerBytes.length + body.length).toLong)
          metaData.longField(7, (headerBytes.length + body.length).toLong)
          metaData.longField(9, 4L)
        }
      }
      rowGroup.longField(2, (headerBytes.length + body.length).toLong)
      rowGroup.longField(3, msbs.length.toLong)
    }
    footer.textField(6, "scarlet-uuid-test")
    footer.stop()
    val footerBytes = footer.bytes
    val out = ByteArrayOutputStream()
    out.write(Array[Byte]('P', 'A', 'R', '1'))
    out.write(page)
    out.write(footerBytes)
    out.write(littleEndianLength(footerBytes.length))
    out.write(Array[Byte]('P', 'A', 'R', '1'))
    out.toByteArray

  private def littleEndianLength(length: Int): Array[Byte] =
    Array(
      (length & 0xff).toByte,
      ((length >>> 8) & 0xff).toByte,
      ((length >>> 16) & 0xff).toByte,
      ((length >>> 24) & 0xff).toByte,
    )

  "a Parquet leaf" should "map bare BYTE_ARRAY to Binary and FIXED(16) to Uuid" in {
    val binary = LeafSchema(
      "b",
      ParquetFormat.TypeByteArray,
      optional = true,
      None,
      None,
      None,
      None,
      None,
      None,
    )
    binary.kind shouldBe ColumnKind.Binary
    val utf8 = LeafSchema(
      "s",
      ParquetFormat.TypeByteArray,
      optional = true,
      None,
      Some(ParquetFormat.ConvertedUtf8),
      None,
      None,
      None,
      None,
    )
    utf8.kind shouldBe ColumnKind.Utf8
    val uuid = LeafSchema(
      "u",
      ParquetFormat.TypeFixed,
      optional = true,
      Some(16),
      None,
      None,
      None,
      None,
      None,
    )
    uuid.kind shouldBe ColumnKind.Uuid
    for length <- Vector(1, 4, 8, 15, 17) do
      val leaf = LeafSchema(
        "x",
        ParquetFormat.TypeFixed,
        optional = true,
        Some(length),
        None,
        None,
        None,
        None,
        None,
      )
      leaf.kind match
        case ColumnKind.Unsupported(reason) =>
          reason should include("FIXED_LEN_BYTE_ARRAY without a decimal annotation")
        case other => fail(s"expected an unsupported kind, got $other")
  }

  "the buffer" should "build binary and uuid columns for matching fields" in {
    val binaryLeaf = LeafSchema(
      "b",
      ParquetFormat.TypeByteArray,
      optional = true,
      None,
      None,
      None,
      None,
      None,
      None,
    )
    val uuidLeaf = LeafSchema(
      "u",
      ParquetFormat.TypeFixed,
      optional = true,
      Some(16),
      None,
      None,
      None,
      None,
      None,
    )
    ColumnBuffer.of(ColumnField("b", ColumnKind.Binary), binaryLeaf) shouldBe a[BinaryBuffer]
    ColumnBuffer.of(ColumnField("u", ColumnKind.Uuid), uuidLeaf) shouldBe a[UuidBuffer]
  }

end TestBinaryUuidParquet
