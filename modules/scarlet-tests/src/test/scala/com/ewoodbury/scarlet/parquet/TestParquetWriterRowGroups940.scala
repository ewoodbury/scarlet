package com.ewoodbury.scarlet.parquet

import java.io.{ByteArrayOutputStream, IOException, OutputStream}
import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters.*

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Assignment 940: [[ParquetWriter]] writes one row group at a time through the live output stream,
 * and the path form renames a temporary sibling file into place only on success. The golden bytes
 * below were captured from the pre-change writer (collect everything, assemble the whole file in
 * memory) for the same input and settings; the streamed writer must match them byte for byte. They
 * were changed once: the footer had a column order for the root too, so PyArrow refused the file.
 */
class TestParquetWriterRowGroups940 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("txt", ColumnKind.Utf8),
    ColumnField("f", ColumnKind.Float64),
  )

  private val table = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5)),
      WideInput.nullableStrings(
        "txt",
        Array("a", "bb", "ccc", "dd", "e"),
        Array(true, true, false, true, true),
      ),
      WideInput.doubles("f", Array(1.5, 2.5, 3.5, 4.5, 5.5)),
    ),
    1,
  )

  private val goldenHex =
    "504152311500151c151c2c1504150015061506000002000000040101000000020000001911001918040100000019180402000000150019160000191c1608153e160000001500152215222c150415001506150600000200000004010100000061020000006262191100191801611918026262150019160000191c1688011544160000001500152c152c2c15041500150615060000020000000401000000000000f83f0000000000000440191100191800191800150019160000191c168602154e160000001500151c151c2c1504150015061506000002000000040103000000040000001911001918040300000019180404000000150019160000191c168803153e160000001500151c151c2c15041500150615060000040000000200020102000000646419110019180264641918026464150019160200191c168a04153e160000001500152c152c2c150415001506150600000200000004010000000000000c400000000000001240191100191800191800150019160000191c168405154e160000001500151415142c15021500150615060000020000000201050000001911001918040500000019180405000000150019160000191c1686061536160000001500151615162c1502150015061506000002000000020101000000651911001918016519180165150019160000191c1680071538160000001500151c151c2c150215001506150600000200000002010000000000001640191100191800191800150019160000191c16f007153e160000001502194c4806736368656d61150600150225021802696400150c2502180374787425004c1c000000150a250218016600160a193c193c26081c150219250006191802696415001604163e163e26083c36002804020000001804010000000000167415141646152e002688011c150c1925000619180374787415001604164416442688013c360028026262180161000016f001151616cc011524002686021c150a192500061918016615001604164e164e2686023c3600000016f202151616d402151e0016d001160400193c2688031c150219250006191802696415001604163e163e2688033c3600280404000000180403000000000016f403151616c603152e00268a041c150c1925000619180374787415001604163e163e268a043c36022802646418026464000016ee04151616c8041526002684051c150a192500061918016615001604164e164e2684053c3600000016f005151616d205151e0016ca01160400193c2686061c150219250006191802696415001602163616362686063c3600280405000000180405000000000016ea06151616bc06152e002680071c150c1925000619180374787415001602163816382680073c3600280165180165000016da07151616b80715220026f0071c150a192500061918016615001602163e163e26f0073c3600000016cc08151616ae08151e0016ac01160200280f736361726c65742d70617271756574193c1c00001c00001c0000001802000050415231"

  private def leftoverFiles(dir: Path): List[String] =
    val stream = Files.list(dir)
    try stream.iterator().asScala.toList.map(_.getFileName.toString).sorted
    finally stream.close()

  "the streamed writer" should "match the pre-change writer byte for byte" in {
    val out = new ByteArrayOutputStream()
    ParquetWriter.write(table, out, rowGroupRows = 2)
    out.toByteArray shouldBe java.util.HexFormat.of().parseHex(goldenHex)
  }

  "the path form" should "write the same golden bytes" in {
    val dir = Files.createTempDirectory("parquet-row-groups-940")
    val path = dir.resolve("out.parquet")
    ParquetWriter.write(table, path, rowGroupRows = 2)
    Files.readAllBytes(path) shouldBe java.util.HexFormat.of().parseHex(goldenHex)
    leftoverFiles(dir) shouldBe List("out.parquet")
  }

  "the path form" should "round-trip through ParquetReader" in {
    val dir = Files.createTempDirectory("parquet-row-groups-940")
    val path = dir.resolve("round.parquet")
    ParquetWriter.write(table, path, rowGroupRows = 2)
    val rows = ParquetReader.read(path, schema).collect().toVector
    rows.length shouldBe 5
    rows.headOption.map(_.cells) shouldBe Some(
      Vector(
        com.ewoodbury.scarlet.core.Cell.Int32(1),
        com.ewoodbury.scarlet.core.Cell.Utf8("a"),
        com.ewoodbury.scarlet.core.Cell.Float64(1.5),
      ),
    )
  }

  "the path form" should "leave no final file when a row fails" in {
    val bad = Dataset.from(
      Vector(
        Row(
          Vector(ColumnField("id", ColumnKind.Int32)),
          Vector(com.ewoodbury.scarlet.core.Cell.Utf8("not an int")),
        ),
      ),
    )
    val dir = Files.createTempDirectory("parquet-row-groups-940")
    val path = dir.resolve("bad.parquet")
    val thrown = the[IllegalArgumentException] thrownBy ParquetWriter.write(bad, path)
    thrown.getMessage should include("expected Int32")
    Files.exists(path) shouldBe false
    leftoverFiles(dir) shouldBe List[String]()
  }

  "the stream form" should "write bytes before the whole file is produced" in {
    val failing = new FailingAfter(20)
    val thrown = the[IOException] thrownBy ParquetWriter.write(table, failing, rowGroupRows = 1)
    thrown.getMessage shouldBe "injected failure"
    // The PAR1 magic and the first row group's first column chunk went out before the
    // failure; a writer that held the whole file would have written nothing.
    failing.bytesWritten shouldBe 20
    failing.bytesWritten should be < goldenHex.length / 2
  }

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class FailingAfter(limit: Int) extends OutputStream:
    private var written: Int = 0
    def bytesWritten: Int = written
    override def write(byte: Int): Unit =
      if written >= limit then throw new IOException("injected failure")
      written += 1
    override def write(bytes: Array[Byte], offset: Int, length: Int): Unit =
      if written + length > limit then
        written = limit
        throw new IOException("injected failure")
      written += length
