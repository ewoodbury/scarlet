package com.ewoodbury.scarlet.parquet

import java.io.ByteArrayOutputStream
import java.nio.file.{Files, Path}
import java.util.Arrays

import scala.util.{Random, Try}

import io.airlift.compress.snappy.SnappyCompressor
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{WideColumns, WideInput}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{ParquetReaderInternal, SnappyPage}

/** A Snappy page read in steps holds the same bytes as one read whole, or is refused. */
@SuppressWarnings(
  Array("org.wartremover.warts.Var"),
)
class TestSnappyPage extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private def packed(bytes: Array[Byte]): Array[Byte] =
    val compressor = new SnappyCompressor
    val room = new Array[Byte](compressor.maxCompressedLength(bytes.length))
    Arrays.copyOf(room, compressor.compress(bytes, 0, bytes.length, room, 0, room.length))

  /** Reads `block` in steps of up to `step` bytes and checks that only its own range changes. */
  private def read(block: Array[Byte], length: Int, step: Int, random: Random): Array[Byte] =
    val at = random.nextInt(40)
    val out = Array.fill[Byte](at + length + 24)(0x55.toByte)
    val page = new SnappyPage
    page.open(block, block.length, out, at, length)
    var goal = at
    while goal < at + length do
      goal = math.min(at + length, goal + 1 + random.nextInt(step))
      page.fill(goal)
      page.ready should be >= goal
      page.ready should be <= at + length
    out.take(at).forall(_ == 0x55.toByte) shouldBe true
    out.drop(at + length).forall(_ == 0x55.toByte) shouldBe true
    Arrays.copyOfRange(out, at, at + length)

  "a compressed page" should "read back in steps of any size" in {
    val random = new Random(7)
    (0 until 200).foreach { round =>
      val length = if round % 5 == 0 then random.nextInt(200000) else random.nextInt(3000)
      val period = 1 + random.nextInt(40)
      val spread = 1 + random.nextInt(255)
      val bytes = new Array[Byte](length)
      (0 until length).foreach { i =>
        bytes(i) =
          if i >= period && random.nextInt(12) != 0 then bytes(i - period)
          else random.nextInt(spread).toByte
      }
      Vector(1 + random.nextInt(50), 5000, 1 << 20).foreach { step =>
        if step > 100 || length < 5000 then
          Arrays.equals(read(packed(bytes), length, step, random), bytes) shouldBe true
      }
    }
  }

  "every kind of element" should "write what its definition says" in {
    val random = new Random(11)
    (0 until 300).foreach { _ =>
      val block = new ByteArrayOutputStream
      val expected = new Array[Byte](1 << 16)
      var filled = 0
      def literal(length: Int, width: Int): Unit =
        if width == 0 then block.write((length - 1) << 2)
        else
          block.write((59 + width) << 2)
          (0 until width).foreach(b => block.write((length - 1) >>> (8 * b)))
        (0 until length).foreach { _ =>
          val value = random.nextInt(256)
          block.write(value)
          expected(filled) = value.toByte
          filled += 1
        }
      literal(1 + random.nextInt(30), 0)
      (0 until 60).foreach { _ =>
        val reach =
          1 + random.nextInt(math.min(filled, if random.nextBoolean() then 20 else 60000))
        random.nextInt(6) match
          case 0 => literal(1 + random.nextInt(60), 0)
          case 1 => literal(1 + random.nextInt(250), 1)
          case 2 => literal(1 + random.nextInt(900), 2 + random.nextInt(3))
          case kind =>
            val short = kind == 3 && reach < 2048
            val length = if short then 4 + random.nextInt(8) else 1 + random.nextInt(64)
            if short then
              block.write(1 | ((length - 4) << 2) | ((reach >>> 8) << 5))
              block.write(reach)
            else
              val width = if kind == 4 then 4 else 2
              block.write((if width == 4 then 3 else 2) | ((length - 1) << 2))
              (0 until width).foreach(b => block.write(reach >>> (8 * b)))
            (0 until length).foreach { _ =>
              expected(filled) = expected(filled - reach)
              filled += 1
            }
      }
      val header = new ByteArrayOutputStream
      var left = filled
      while left >= 128 do
        header.write((left & 127) | 128)
        left = left >>> 7
      header.write(left)
      val whole = header.toByteArray ++ block.toByteArray
      val step = if random.nextBoolean() then 1 << 20 else 1 + random.nextInt(500)
      Arrays.equals(
        read(whole, filled, step, random),
        Arrays.copyOf(expected, filled),
      ) shouldBe true
    }
  }

  "a damaged page" should "be refused or read, and never write outside its range" in {
    val random = new Random(13)
    val bytes =
      Array.tabulate[Byte](6000)(i => (if i % 7 < 4 then i / 90 else random.nextInt(90)).toByte)
    val block = packed(bytes)
    var refused = 0
    (0 until 4000).foreach { round =>
      val damaged =
        if round % 9 == 0 then block.take(random.nextInt(block.length)) else block.clone()
      if damaged.length > 0 then
        (0 to random.nextInt(4)).foreach { _ =>
          damaged(random.nextInt(damaged.length)) = random.nextInt(256).toByte
        }
      val out = Array.fill[Byte](bytes.length + 64)(0x55.toByte)
      val page = new SnappyPage
      val tried = Try {
        page.open(damaged, damaged.length, out, 32, bytes.length)
        page.fill(32 + bytes.length)
      }
      tried.failed.foreach { error =>
        refused += 1
        val named = error match
          case _: IllegalArgumentException | _: IndexOutOfBoundsException => true
          case _ => false
        withClue(error.toString)(named shouldBe true)
      }
      out.take(32).forall(_ == 0x55.toByte) shouldBe true
      out.takeRight(32).forall(_ == 0x55.toByte) shouldBe true
    }
    refused should be > 1000
  }

  it should "be refused when bytes follow its end" in {
    val bytes = Array.tabulate[Byte](500)(i => (i * 31).toByte)
    val page = new SnappyPage
    val block = packed(bytes) ++ Array[Byte](0, 1)
    page.open(block, block.length, new Array[Byte](500), 0, 500)
    val error = intercept[IllegalArgumentException](page.fill(500))
    error.getMessage should include("corrupt")
  }

  private val rows = 30000

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("big", ColumnKind.Int64),
    ColumnField("ratio", ColumnKind.Float64),
    ColumnField("small", ColumnKind.Float32),
    ColumnField("at", ColumnKind.Timestamp),
    ColumnField("cost", ColumnKind.Decimal(15, 2)),
    ColumnField("text", ColumnKind.Utf8),
    ColumnField("maybe", ColumnKind.Utf8),
    ColumnField("bytes", ColumnKind.Binary),
  )

  private def columns: Vector[WideInput] =
    val random = new Random(19)
    val words = Array("shop", "google", "special", "requests", "caf\u00e9", "http://www.")
    def text(i: Int): String =
      Vector
        .fill(1 + random.nextInt(9))(words(random.nextInt(words.length)))
        .mkString("/") + i.toString
    val texts = Array.tabulate(rows)(text)
    Vector(
      WideInput.ints("id", Array.tabulate(rows)(i => i)),
      WideInput.longs("big", Array.tabulate(rows)(i => i.toLong * 1000003L)),
      WideInput.doubles("ratio", Array.tabulate(rows)(i => i / 7.0)),
      WideInput.floats("small", Array.tabulate(rows)(i => i / 3.0f)),
      WideInput.timestamps("at", Array.tabulate(rows)(i => 1700000000000000L + i * 977L)),
      WideInput.decimals("cost", 15, 2, Array.tabulate(rows)(i => i * 37L)),
      WideInput.strings("text", texts),
      WideInput.nullableStrings("maybe", texts, Array.tabulate(rows)(_ % 11 != 3)),
      WideInput.binaries("bytes", texts.map(t => BinaryBytes(t.getBytes("UTF-8")))),
    )

  private def scan(
      path: Path,
      names: Vector[String],
      predicate: Option[TablePredicate],
  ): Vector[Vector[Cell]] =
    val batches = ParquetReaderInternal.openBatches(path, schema, Some(names), predicate)
    try batches.toVector.flatMap(inputs => WideColumns(inputs).rows.map(_.cells))
    finally batches.close()

  "a file of long Snappy pages" should "give the rows of the uncompressed file" in {
    val dir = Files.createTempDirectory("snappy-pages")
    val (plain, snappy) = (dir.resolve("plain.parquet"), dir.resolve("snappy.parquet"))
    val table = DatasetPlans.ofColumns(columns, 1)
    ParquetWriter.write(table, plain)
    ParquetWriter.write(table, snappy, compression = ParquetCompression.Snappy)
    Files.size(snappy) should be < Files.size(plain)
    def id(op: TableCompareOp, value: Int) = TablePredicate.Compare("id", op, Cell.Int32(value))
    def like(name: String, op: TableCompareOp, text: String) =
      TablePredicate.Compare(name, op, Cell.Utf8(text))
    val few = TablePredicate.Or(id(TableCompareOp.Eq, 9000), id(TableCompareOp.Eq, 17001))
    val predicates = Vector(
      None,
      Some(few),
      Some(id(TableCompareOp.Lt, 6000)),
      Some(id(TableCompareOp.Gt, 27000)),
      Some(like("text", TableCompareOp.Like, "%google%shop%")),
      Some(like("maybe", TableCompareOp.Like, "%requests/google%")),
      Some(like("text", TableCompareOp.Unlike, "%special%")),
      Some(
        TablePredicate
          .And(id(TableCompareOp.Gt, 12000), like("text", TableCompareOp.Like, "%/shop1%")),
      ),
      Some(TablePredicate.Compare("big", TableCompareOp.Gt, Cell.Int64(29000L * 1000003L))),
    )
    val names = schema.map(_.name)
    predicates.foreach { predicate =>
      (names +: names.map(name => Vector(name))).foreach { chosen =>
        withClue(s"$predicate $chosen: ") {
          val expected = scan(plain, chosen, predicate)
          expected.nonEmpty shouldBe true
          (scan(snappy, chosen, predicate) == expected) shouldBe true
        }
      }
    }
    Vector(plain, snappy, dir).foreach(Files.delete)
  }
