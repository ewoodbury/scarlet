package com.ewoodbury.scarlet.parquet

import java.nio.file.Files

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.Rle
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 674: dictionary indices unpack a whole word at a time, fully present optional columns
 * skip definition-level expansion, and PLAIN longs are bulk-copied.
 */
class TestBulkDecode674 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def pack(values: Array[Int], bitWidth: Int, prefix: Array[Byte]): Array[Byte] =
    val groups = (values.length + 7) / 8
    val header = (groups << 1) | 1
    val body = new Array[Byte](groups * bitWidth)
    var bit = 0
    values.foreach { value =>
      var b = 0
      while b < bitWidth do
        if ((value >>> b) & 1) == 1 then
          val at = bit + b
          body(at >>> 3) = (body(at >>> 3) | (1 << (at & 7))).toByte
        b += 1
      bit += bitWidth
    }
    val head =
      if header < 128 then Array(header.toByte)
      else Array(((header & 0x7f) | 0x80).toByte, (header >>> 7).toByte)
    prefix ++ head ++ body

  "word-at-a-time unpacking" should "match the values for every bit width 1 to 32" in {
    (1 to 32).foreach { width =>
      val mask = if width == 32 then -1 else (1 << width) - 1
      Vector(1, 7, 8, 9, 63, 64, 65, 100, 257, 1000).foreach { count =>
        val values =
          Array.tabulate(count)(i => ((i * 2654435761L + width) & 0xffffffffL).toInt & mask)
        val bytes = pack(values, width, Array.emptyByteArray)
        withClue(s"width $width count $count") {
          Rle.decodeInts(bytes, 0, count, width).toVector shouldBe values.toVector
        }
        // A run that starts after other bytes, and a count that stops inside the run.
        val offset = pack(values, width, Array[Byte](9, 9, 9))
        val partial = math.max(1, count / 2)
        withClue(s"offset width $width count $count partial $partial") {
          Rle.decodeInts(offset, 3, partial, width).toVector shouldBe values.take(partial).toVector
        }
      }
    }
  }

  it should "decode a bit-packed run that ends exactly at the end of the array" in {
    val values = Array.tabulate(80)(i => i % 16)
    val bytes = pack(values, 4, Array.emptyByteArray)
    Rle.decodeInts(bytes, 0, 80, 4).toVector shouldBe values.toVector
  }

  private def comparable(result: QueryResult): Vector[Vector[Cell]] = result match
    case QueryResult.Rows(rows) => rows.collect().map(_.cells).toVector
    case QueryResult.Value(Some(value), _) => Vector(Vector(Cell.Int64(value)))
    case QueryResult.Value(None, _) => Vector(Vector(Cell.Null))

  "fully present and mixed optional columns" should "read the same rows as the in-memory table" in {
    val n = 30000
    val dir = Files.createTempDirectory("scarlet-bulk-674")
    val path = dir.resolve("data.parquet")
    try
      val columns = Vector(
        WideInput.ints("id", Array.tabulate(n)(identity)),
        WideInput.longs("l", Array.tabulate(n)(i => i.toLong * 1000003L)),
        WideInput.nullableLongs(
          "nl",
          Array.tabulate(n)(i => -i.toLong * 77L),
          Array.tabulate(n)(i => i % 5 != 0),
        ),
        WideInput.nullableInts(
          "mixed",
          Array.tabulate(n)(i => i * 3),
          // Fully present for the first half, mixed afterwards.
          Array.tabulate(n)(i => i < n / 2 || i % 4 != 0),
        ),
        WideInput.strings("dict", Array.tabulate(n)(i => "d" + (i % 300))),
        WideInput.nullableStrings(
          "nd",
          Array.tabulate(n)(i => "s" + (i % 1000)),
          Array.tabulate(n)(i => i % 6 != 1),
        ),
        WideInput.decimals("dec", 12, 2, Array.tabulate(n)(i => (i * 13 % 100000).toLong)),
        WideInput.doubles("f", Array.tabulate(n)(i => i / 7.0)),
      )
      val schema = Vector(
        ColumnField("id", ColumnKind.Int32),
        ColumnField("l", ColumnKind.Int64),
        ColumnField("nl", ColumnKind.Int64),
        ColumnField("mixed", ColumnKind.Int32),
        ColumnField("dict", ColumnKind.Utf8),
        ColumnField("nd", ColumnKind.Utf8),
        ColumnField("dec", ColumnKind.Decimal(12, 2)),
        ColumnField("f", ColumnKind.Float64),
      )
      ParquetWriter.write(DatasetPlans.ofColumns(columns, 1), path, rowGroupRows = 7000)
      val lazyTables: Map[String, Dataset[Row]] =
        Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))
      val eagerTables: Map[String, Dataset[Row]] = Map("t" -> ParquetReader.read(path, schema))
      val queries = Vector(
        "select * from t",
        "select l, nl, mixed, dict, nd, dec, f from t where id >= 14000 and id < 16000",
        "select nl, mixed from t where nl is null",
        "select mixed, nd from t where mixed is null or nd is null",
        "select dict, count(*) as c, sum(l) as s from t group by dict",
        "select sum(dec) as s, min(nl) as m, max(f) as x from t",
        "select id, nd from t where nd = 's17'",
      )
      queries.foreach { sql =>
        withClue(sql) {
          comparable(Sql.run(sql, lazyTables)).map(_.toString).sorted shouldBe
            comparable(Sql.run(sql, eagerTables)).map(_.toString).sorted
        }
      }
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)
  }
