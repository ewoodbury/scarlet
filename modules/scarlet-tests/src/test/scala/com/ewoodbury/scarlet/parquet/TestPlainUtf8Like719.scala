package com.ewoodbury.scarlet.parquet

import java.io.RandomAccessFile
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{LikeMatch, WideColumns}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.{
  ParquetFormat,
  ParquetMeta,
  ParquetReaderInternal,
  ThriftReader,
}

/**
 * LIKE on PLAIN UTF-8 page bytes (assignment 719). The pushed scan must agree with
 * [[LikeMatch.matches]] for prefix, suffix, substring, multi-literal, `_`, `%`, `NOT LIKE`,
 * non-ASCII, astral characters, and nulls, on both PLAIN and dictionary pages.
 */
class TestPlainUtf8Like719 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
  )

  "matchesUtf8" should "agree with LikeMatch.matches, including invalid UTF-8" in {
    val patterns = Vector(
      "",
      "%",
      "%%",
      "a",
      "a%",
      "%a",
      "%a%",
      "a%b",
      "%ab%cd%",
      "a_c",
      "_",
      "__",
      "100%",
      "%é%",
      "é",
      "\uFFFD",
      "%\uFFFD%",
      "_a%",
      "__-%",
    )
    val samples = Vector(
      Array.emptyByteArray,
      "google".getBytes(StandardCharsets.UTF_8),
      "caf\u00e9".getBytes(StandardCharsets.UTF_8),
      "\uD83D\uDE00-id".getBytes(StandardCharsets.UTF_8),
      "e\u0301".getBytes(StandardCharsets.UTF_8),
      Array[Byte](0xff.toByte),
      Array[Byte](0xff.toByte, 'a'.toByte),
      Array[Byte](0xc3.toByte),
      Array[Byte](0xc3.toByte, 'A'.toByte),
      Array[Byte](0xc3.toByte, 0xa9.toByte),
      Array[Byte](0xef.toByte, 0xbf.toByte, 0xbd.toByte),
      Array[Byte](0xf0.toByte, 0x9f.toByte, 0x98.toByte, 0x80.toByte),
      Array[Byte]('x'.toByte, 0x80.toByte, 'y'.toByte),
      "xxgooglezz".getBytes(StandardCharsets.UTF_8),
    )
    patterns.foreach { pattern =>
      samples.foreach { bytes =>
        agree(bytes, 0, bytes.length, pattern)
        if bytes.length >= 3 then agree(bytes, 1, bytes.length - 2, pattern)
      }
    }
  }

  "a match near the end of one page" should "not hide the first matches of a page reached by a skip" in {
    val rows = 60000
    // Pages hold 20,000 rows. Only the first chunk and rows from 24,576 on pass the id filter.
    val ids = Array.tabulate(rows)(i => if i < 4096 || i >= 24576 then 1 else 0)
    val names = Array.tabulate(rows) { i =>
      if i == 19500 || i % 977 == 600 && i > 24576 then s"row google $i" else s"row number $i"
    }
    val present = Array.fill(rows)(true)
    withFile(ids, names, present) { path =>
      assertPlain(path)
      val chosen = TablePredicate.Compare("id", TableCompareOp.Eq, Cell.Int32(1))
      check(path, ids, names, present, TablePredicate.And(chosen, like("%google%")))
      check(path, ids, names, present, TablePredicate.And(chosen, unlike("%google%")))
    }
  }

  "a PLAIN UTF-8 scan" should "match the in-memory filter" in {
    val (ids, names, present) = plainColumns(5000)
    withFile(ids, names, present) { path =>
      assertPlain(path)
      check(path, ids, names, present, like("%google%"))
      check(path, ids, names, present, like("prefix%"))
      check(path, ids, names, present, like("%suffix"))
      check(path, ids, names, present, like("%mid%"))
      check(path, ids, names, present, like("%ab%cd%"))
      check(path, ids, names, present, like("a_c-%"))
      check(path, ids, names, present, like("%"))
      check(path, ids, names, present, like("%%"))
      check(path, ids, names, present, like(""))
      check(path, ids, names, present, like("100%"))
      check(path, ids, names, present, unlike("%google%"))
      check(path, ids, names, present, like("%é%"))
      check(path, ids, names, present, like("%e%"))
      check(path, ids, names, present, like("__-%"))
      check(path, ids, names, present, like("_-%"))
      check(path, ids, names, present, like("%special%requests%"))
      check(
        path,
        ids,
        names,
        present,
        TablePredicate.And(like("%a%"), unlike("%google%")),
      )
      check(
        path,
        ids,
        names,
        present,
        TablePredicate.And(
          TablePredicate.Compare("id", TableCompareOp.Ge, Cell.Int32(100)),
          like("%google%"),
        ),
      )
      val exact = "google-g-11"
      check(
        path,
        ids,
        names,
        present,
        TablePredicate.Compare("name", TableCompareOp.Eq, Cell.Utf8(exact)),
      )
    }
  }

  it should "match across a PLAIN page boundary" in {
    val (ids, names, present) = plainColumns(20001)
    withFile(ids, names, present) { path =>
      assertPlain(path)
      check(path, ids, names, present, like("%google%"))
      check(path, ids, names, present, like("a_c-%"))
      check(path, ids, names, present, unlike("%suffix"))
    }
  }

  it should "match equality on every kind of text" in {
    val (ids, unique, present) = plainColumns(20001)
    // Every third text repeats, so a chunk holds both repeated and single texts.
    val names = Array.tabulate(ids.length)(i =>
      if i % 3 == 0 then s"caf\u00e9 number ${i % 7}" else unique(i),
    )
    withFile(ids, names, present) { path =>
      assertPlain(path)
      Vector("", "caf\u00e9 number 3", unique(20000), unique(19999), "absent", "caf").foreach {
        text =>
          Vector(TableCompareOp.Eq, TableCompareOp.Ne).foreach { op =>
            check(path, ids, names, present, TablePredicate.Compare("name", op, Cell.Utf8(text)))
          }
      }
    }
  }

  it should "read malformed text as its replacement characters" in {
    val rows = 9000
    val ids = Array.tabulate(rows)(identity)
    val present = Array.tabulate(rows)(i => i % 23 != 0)
    // The first letter of these becomes a byte that no UTF-8 text holds.
    def broken(row: Int): Boolean = row > 5000 && row % 1000 < 2
    val names = Array.tabulate(rows)(i => if broken(i) then "#####same" else s"row number $i")
    withFile(ids, names, present) { path =>
      assertPlain(path)
      val bytes = Files.readAllBytes(path)
      val mark = "#####same".getBytes(StandardCharsets.UTF_8)
      val found = (0 to bytes.length - mark.length).filter(at =>
        java.util.Arrays.equals(bytes, at, at + mark.length, mark, 0, mark.length),
      )
      // Two different bad bytes read as one and the same text.
      found.zipWithIndex.foreach((at, turn) =>
        bytes(at) = (if turn % 2 == 0 then 0xff else 0xfe).toByte,
      )
      found.size should be >= 6
      val _ = Files.write(path, bytes)
      val shown = Array.tabulate(rows)(i => if broken(i) then "\ufffd####same" else names(i))
      val any = TablePredicate.Compare("id", TableCompareOp.Ge, Cell.Int32(0))
      scan(path, any) shouldBe Vector.tabulate(rows)(i =>
        Vector(Cell.Int32(i), if present(i) then Cell.Utf8(shown(i)) else Cell.Null),
      )
      check(path, ids, shown, present, like("%same"))
      check(
        path,
        ids,
        shown,
        present,
        TablePredicate.Compare("name", TableCompareOp.Ne, Cell.Utf8("row number 1")),
      )
    }
  }

  it should "match a Snappy PLAIN page" in {
    val (ids, names, present) = plainColumns(5000)
    withFile(ids, names, present, ParquetCompression.Snappy) { path =>
      assertPlain(path)
      check(path, ids, names, present, like("%google%"))
      check(path, ids, names, present, like("__-%"))
      check(path, ids, names, present, unlike("%mid%"))
    }
  }

  "a dictionary page" should "keep coded LIKE evaluation" in {
    val catalog = Array(
      "google",
      "prefix",
      "x-suffix",
      "aa-mid-zz",
      "abXcdY",
      "abc",
      "adc",
      "ac",
      "abbc",
      "caf\u00e9",
      "e\u0301",
      "\uD83D\uDE00",
      "special requests",
      "special other",
      "",
      "100%",
      "Z",
    )
    val n = 5000
    val ids = Array.tabulate(n)(i => i)
    val present = Array.tabulate(n)(i => i % 19 != 0)
    val names = Array.tabulate(n)(i => catalog(i % catalog.length))
    withFile(ids, names, present) { path =>
      assertDictionary(path)
      check(path, ids, names, present, like("%google%"))
      check(path, ids, names, present, like("prefix%"))
      check(path, ids, names, present, like("%suffix"))
      check(path, ids, names, present, like("%mid%"))
      check(path, ids, names, present, like("%ab%cd%"))
      check(path, ids, names, present, like("a_c"))
      check(path, ids, names, present, like("%"))
      check(path, ids, names, present, like(""))
      check(path, ids, names, present, unlike("%google%"))
      check(path, ids, names, present, like("%é%"))
      check(path, ids, names, present, like("_"))
      check(path, ids, names, present, like("__"))
      check(path, ids, names, present, like("100%"))
      check(path, ids, names, present, like("%special%requests%"))
      check(
        path,
        ids,
        names,
        present,
        TablePredicate.And(like("%a%"), unlike("%é%")),
      )
    }
  }

  private def agree(bytes: Array[Byte], offset: Int, length: Int, pattern: String): Unit =
    val text = new String(bytes, offset, length, StandardCharsets.UTF_8)
    LikeMatch.matchesUtf8(bytes, offset, length, pattern) shouldBe LikeMatch.matches(text, pattern)

  private def like(pattern: String): TablePredicate =
    TablePredicate.Compare("name", TableCompareOp.Like, Cell.Utf8(pattern))

  private def unlike(pattern: String): TablePredicate =
    TablePredicate.Compare("name", TableCompareOp.Unlike, Cell.Utf8(pattern))

  private def plainColumns(n: Int): (Array[Int], Array[String], Array[Boolean]) =
    val ids = Array.tabulate(n)(i => i)
    val present = Array.tabulate(n)(i => i % 23 != 0)
    val names = Array.tabulate(n) { i =>
      val body = i % 11 match
        case 0 => s"google-g-$i"
        case 1 => s"prefix-$i"
        case 2 => s"x-$i-suffix"
        case 3 => s"aa-mid-zz-$i"
        case 4 => s"abXcdY-$i"
        case 5 => s"a${if i % 2 == 0 then "b" else "q"}c-$i"
        case 6 => s"ac-$i"
        case 7 => s"caf\u00e9-$i"
        case 8 => s"e\u0301-$i"
        case 9 => s"\uD83D\uDE00-$i"
        case _ => s"special-requests-$i"
      if i % 29 == 0 then "" else body
    }
    (ids, names, present)

  private def check(
      path: Path,
      ids: Array[Int],
      names: Array[String],
      present: Array[Boolean],
      predicate: TablePredicate,
  ): Unit =
    scan(path, predicate) shouldBe expected(ids, names, present, predicate)

  private def expected(
      ids: Array[Int],
      names: Array[String],
      present: Array[Boolean],
      predicate: TablePredicate,
  ): Vector[Vector[Cell]] =
    (0 until ids.length).flatMap { i =>
      if present(i) && keep(predicate, ids(i), names(i)) then
        Some(Vector(Cell.Int32(ids(i)), Cell.Utf8(names(i))))
      else None
    }.toVector

  private def keep(predicate: TablePredicate, id: Int, name: String): Boolean = predicate match
    case TablePredicate.And(left, right) => keep(left, id, name) && keep(right, id, name)
    case TablePredicate.Compare("id", TableCompareOp.Ge, Cell.Int32(bound)) => id >= bound
    case TablePredicate.Compare("id", TableCompareOp.Eq, Cell.Int32(bound)) => id == bound
    case TablePredicate.Compare("name", TableCompareOp.Eq, Cell.Utf8(lit)) => name == lit
    case TablePredicate.Compare("name", TableCompareOp.Ne, Cell.Utf8(lit)) => name != lit
    case TablePredicate.Compare("name", TableCompareOp.Like, Cell.Utf8(lit)) =>
      LikeMatch.matches(name, lit)
    case TablePredicate.Compare("name", TableCompareOp.Unlike, Cell.Utf8(lit)) =>
      !LikeMatch.matches(name, lit)
    case _ => false

  private def scan(path: Path, predicate: TablePredicate): Vector[Vector[Cell]] =
    val batches = ParquetReaderInternal.openBatches(
      path,
      schema,
      Some(Vector("id", "name")),
      Some(predicate),
    )
    try batches.toVector.flatMap(inputs => WideColumns(inputs).rows.map(_.cells))
    finally batches.close()

  private def withFile[A](
      ids: Array[Int],
      names: Array[String],
      present: Array[Boolean],
      compression: ParquetCompression = ParquetCompression.Uncompressed,
  )(body: Path => A): A =
    val path = Files.createTempFile("scarlet-plain-utf8-like", ".parquet")
    try
      val data = Dataset.fromColumns(
        Vector(
          Column.int32("id", ids),
          Column.nullableUtf8("name", names, present),
        ),
      )
      ParquetWriter.write(data, path, rowGroupRows = ids.length, compression = compression)
      body(path)
    finally Files.deleteIfExists(path)

  private def nameChunk(path: Path): ParquetMeta.ColumnChunkMeta =
    val file = new RandomAccessFile(path.toFile, "r")
    try
      val groups = ParquetMeta.readFooter(file).rowGroups
      groups.lift(0).flatMap(_.chunks.lift(1)) match
        case Some(chunk) => chunk
        case None => fail("missing name column chunk")
    finally file.close()

  private def assertPlain(path: Path): Unit =
    val chunk = nameChunk(path)
    chunk.dictionaryPageOffset.isDefined shouldBe false
    headerAt(path, chunk.dataPageOffset).encoding shouldBe ParquetFormat.Plain

  private def assertDictionary(path: Path): Unit =
    val chunk = nameChunk(path)
    chunk.dictionaryPageOffset.isDefined shouldBe true
    headerAt(path, chunk.dataPageOffset).encoding shouldBe ParquetFormat.RleDictionary

  private def headerAt(path: Path, offset: Long): ParquetMeta.PageHeaderInfo =
    val file = new RandomAccessFile(path.toFile, "r")
    try
      file.seek(offset)
      val window = new Array[Byte](4096)
      val n = file.read(window)
      if n <= 0 then fail(s"no page header at $offset")
      ParquetMeta.parsePageHeader(new ThriftReader(java.util.Arrays.copyOf(window, n)))
    finally file.close()
