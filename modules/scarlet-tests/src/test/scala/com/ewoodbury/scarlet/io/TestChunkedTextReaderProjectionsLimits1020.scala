package com.ewoodbury.scarlet.io

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Assignment 1020: chunked CSV and NDJSON reads at chunk sizes 1, 2 and 3 over row counts 0, 1,
 * one chunk, and one less and one more than a multiple of the chunk size. The chunked reads must
 * match the whole reads, previously returned chunks must keep their values after later chunks
 * reset the builders, and projections and scan limits must behave the same way in both formats. An
 * empty projection is refused by both readers. A malformed record in a chunk the limit never
 * reaches is never read; one in the first chunk is reported even when the limit is smaller than
 * the chunk, because a chunk is parsed whole before the limit slices it. Valid data is also
 * compared with DuckDB's `read_csv` and `read_ndjson`.
 */
final class TestChunkedTextReaderProjectionsLimits1020
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("a", ColumnKind.Int32),
    ColumnField("b", ColumnKind.Utf8),
    ColumnField("c", ColumnKind.Int32),
  )

  private def csvText(n: Int): String =
    ("a,b,c\n" + (1 to n).map(i => s"$i,s$i,${100 + i}").mkString("\n")) + (if n > 0 then "\n"
                                                                            else "")

  private def ndjsonText(n: Int): String =
    (1 to n).map(i => s"""{"a":$i,"b":"s$i","c":${100 + i}}""").mkString("\n") + (if n > 0 then
                                                                                    "\n"
                                                                                  else "")

  private def expected(n: Int): Vector[Vector[Cell]] =
    (1 to n).map(i => Vector(Cell.Int32(i), Cell.Utf8(s"s$i"), Cell.Int32(100 + i))).toVector

  private def bytes(text: String): Array[Byte] = text.getBytes(StandardCharsets.UTF_8)

  private def csvChunks(
      text: String,
      chunkRows: Int,
      projection: Option[Vector[String]] = None,
  ): Vector[Vector[Vector[Cell]]] =
    val iterator = CsvReader.batches(
      new ByteArrayInputStream(bytes(text)),
      schema,
      chunkRows,
      ',',
      hasHeader = true,
      projection,
    )
    val held = if iterator.hasNext then Some(iterator.next()) else None
    val rest =
      Iterator
        .unfold(())(_ => if iterator.hasNext then Some((iterator.next(), ())) else None)
        .toVector
    (held.toVector ++ rest).map(chunk =>
      Dataset.fromColumns(chunk).collect().map(_.cells).toVector,
    )

  private def ndjsonChunks(
      text: String,
      chunkRows: Int,
      projection: Option[Vector[String]] = None,
  ): Vector[Vector[Vector[Cell]]] =
    val iterator = NdjsonReader.batches(
      new ByteArrayInputStream(bytes(text)),
      schema,
      chunkRows,
      projection,
    )
    val held = if iterator.hasNext then Some(iterator.next()) else None
    val rest =
      Iterator
        .unfold(())(_ => if iterator.hasNext then Some((iterator.next(), ())) else None)
        .toVector
    (held.toVector ++ rest).map(chunk =>
      Dataset.fromColumns(chunk).collect().map(_.cells).toVector,
    )

  private def csvWhole(
      text: String,
      projection: Option[Vector[String]] = None,
  ): Vector[Vector[Cell]] =
    IoTestSupport.cellsOf(
      CsvReader.read(new ByteArrayInputStream(bytes(text)), schema, ',', true, projection),
    )

  private def ndjsonWhole(
      text: String,
      projection: Option[Vector[String]] = None,
  ): Vector[Vector[Cell]] =
    IoTestSupport.cellsOf(
      NdjsonReader.read(new ByteArrayInputStream(bytes(text)), schema, projection),
    )

  private def scanRows(
      source: com.ewoodbury.scarlet.core.TableSource,
      limit: Long,
  ): Vector[(Int, String, Int)] =
    val cursor = source.scan(None, Some(limit))
    try
      cursor.toVector.flatMap(batch =>
        (0 until batch.rowCount)
          .map(i => (batch.ints(0)(i), batch.strings(1)(i), batch.ints(2)(i))),
      )
    finally cursor.close()

  private def duckCsv(path: Path): Vector[Vector[String]] =
    Class.forName("org.duckdb.DuckDBDriver")
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val rs = connection
        .createStatement()
        .executeQuery(
          s"select * from read_csv('$path', header = true, all_varchar = true, sample_size = -1) order by 1",
        )
      def loop(): Vector[Vector[String]] =
        if rs.next() then
          Vector(
            if rs.getObject(1) == null then "" else rs.getString(1),
            if rs.getObject(2) == null then "" else rs.getString(2),
            if rs.getObject(3) == null then "" else rs.getString(3),
          ) +: loop()
        else Vector.empty
      loop().reverse
    finally connection.close()

  private def duckNdjson(path: Path): Vector[Vector[String]] =
    Class.forName("org.duckdb.DuckDBDriver")
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val rs = connection
        .createStatement()
        .executeQuery(
          s"select * from read_ndjson('$path', columns = {'a': 'VARCHAR', 'b': 'VARCHAR', 'c': 'VARCHAR'}) order by 1",
        )
      def loop(): Vector[Vector[String]] =
        if rs.next() then
          Vector(
            if rs.getObject(1) == null then "" else rs.getString(1),
            if rs.getObject(2) == null then "" else rs.getString(2),
            if rs.getObject(3) == null then "" else rs.getString(3),
          ) +: loop()
        else Vector.empty
      loop().reverse
    finally connection.close()

  private def asStrings(rows: Vector[Vector[Cell]]): Vector[Vector[String]] =
    rows.map(_.map {
      case Cell.Null => ""
      case Cell.Int32(value) => value.toString
      case Cell.Utf8(value) => value
      case other => throw new IllegalStateException(s"unexpected cell $other")
    })

  "CSV chunking" should "match the whole read at chunk sizes 1, 2 and 3" in {
    for chunkRows <- List(1, 2, 3); n <- List(0, 1, 2, 3, 4, 5, 6, 7) do
      csvChunks(csvText(n), chunkRows).flatten shouldBe expected(n)
      csvChunks(csvText(n), chunkRows).flatten shouldBe csvWhole(csvText(n))
    // Chunk sizes at the builder's initial capacity boundary: 33 rows in chunks of 16.
    csvChunks(csvText(33), 16).map(_.size) shouldBe Vector(16, 16, 1)
    csvChunks(csvText(33), 16).flatten shouldBe expected(33)
  }

  "NDJSON chunking" should "match the whole read at chunk sizes 1, 2 and 3" in {
    for chunkRows <- List(1, 2, 3); n <- List(0, 1, 2, 3, 4, 5, 6, 7) do
      ndjsonChunks(ndjsonText(n), chunkRows).flatten shouldBe expected(n)
      ndjsonChunks(ndjsonText(n), chunkRows).flatten shouldBe ndjsonWhole(ndjsonText(n))
    ndjsonChunks(ndjsonText(33), 16).map(_.size) shouldBe Vector(16, 16, 1)
    ndjsonChunks(ndjsonText(33), 16).flatten shouldBe expected(33)
  }

  it should "keep blank lines out of chunk row counts" in {
    val text =
      "{\"a\":1,\"b\":\"x\",\"c\":101}\n\n{\"a\":2,\"b\":\"y\",\"c\":102}\n \n{\"a\":3,\"b\":\"z\",\"c\":103}\n"
    ndjsonChunks(text, 2).map(_.size) shouldBe Vector(2, 1)
    ndjsonChunks(text, 2).flatten shouldBe ndjsonWhole(text)
  }

  it should "keep a quoted record with a line break in one chunk" in {
    val text = "a,b,c\n1,\"s\n1\",101\n2,s2,102\n"
    csvChunks(text, 1).map(_.size) shouldBe Vector(1, 1)
    csvChunks(text, 1).flatten shouldBe csvWhole(text)
    csvChunks(text, 1).flatten.headOption shouldBe Some(
      Vector(Cell.Int32(1), Cell.Utf8("s\n1"), Cell.Int32(101)),
    )
  }

  "projections" should "reorder and narrow columns in chunked and whole reads" in {
    val reordered =
      Vector(Vector(Cell.Int32(101), Cell.Int32(1)), Vector(Cell.Int32(102), Cell.Int32(2)))
    csvChunks(csvText(2), 1, Some(Vector("c", "a"))).flatten shouldBe reordered
    csvWhole(csvText(2), Some(Vector("c", "a"))) shouldBe reordered
    ndjsonChunks(ndjsonText(2), 1, Some(Vector("c", "a"))).flatten shouldBe reordered
    ndjsonWhole(ndjsonText(2), Some(Vector("c", "a"))) shouldBe reordered
    val single = Vector(Vector(Cell.Utf8("s1")), Vector(Cell.Utf8("s2")))
    csvChunks(csvText(2), 2, Some(Vector("b"))).flatten shouldBe single
    ndjsonChunks(ndjsonText(2), 2, Some(Vector("b"))).flatten shouldBe single
  }

  it should "refuse an empty projection the same way in chunked and whole reads" in {
    val csv =
      the[IllegalArgumentException] thrownBy csvChunks(csvText(1), 1, Some(Vector.empty[String]))
    csv.getMessage should include("a projection needs a column")
    val csvWholeError =
      the[IllegalArgumentException] thrownBy csvWhole(csvText(1), Some(Vector.empty[String]))
    csvWholeError.getMessage should include("a projection needs a column")
    val ndjson = the[IllegalArgumentException] thrownBy ndjsonChunks(
      ndjsonText(1),
      1,
      Some(Vector.empty[String]),
    )
    ndjson.getMessage should include("a projection needs a column")
    val ndjsonWholeError =
      the[IllegalArgumentException] thrownBy ndjsonWhole(ndjsonText(1), Some(Vector.empty[String]))
    ndjsonWholeError.getMessage should include("a projection needs a column")
  }

  "nulls" should "alternate present and absent columns across chunks" in {
    val csv = "a,b,c\n1,,101\n,s2,\n3,s3,103\n"
    val expectedCsv = Vector(
      Vector(Cell.Int32(1), Cell.Null, Cell.Int32(101)),
      Vector(Cell.Null, Cell.Utf8("s2"), Cell.Null),
      Vector(Cell.Int32(3), Cell.Utf8("s3"), Cell.Int32(103)),
    )
    csvChunks(csv, 2).flatten shouldBe expectedCsv
    csvChunks(csv, 2).flatten shouldBe csvWhole(csv)
    val ndjson = "{\"a\":1,\"c\":101}\n{\"b\":\"s2\"}\n{\"a\":3,\"b\":\"s3\",\"c\":null}\n"
    val expectedNdjson = Vector(
      Vector(Cell.Int32(1), Cell.Null, Cell.Int32(101)),
      Vector(Cell.Null, Cell.Utf8("s2"), Cell.Null),
      Vector(Cell.Int32(3), Cell.Utf8("s3"), Cell.Null),
    )
    ndjsonChunks(ndjson, 2).flatten shouldBe expectedNdjson
    ndjsonChunks(ndjson, 2).flatten shouldBe ndjsonWhole(ndjson)
  }

  "scan limits" should "stop at 0, within a chunk, past a chunk, and past the end" in {
    val dir = IoTestSupport.tempDir("scarlet-1020-limits")
    val csv = dir.resolve("rows.csv")
    val ndjson = dir.resolve("rows.ndjson")
    Files.writeString(csv, csvText(7))
    Files.writeString(ndjson, ndjsonText(7))
    try
      for limit <- List(0L, 1L, 2L, 3L, 7L, 99L) do
        scanRows(CsvReader.source(csv, schema, chunkRows = 2), limit) shouldBe
          (1 to limit.toInt.min(7)).map(i => (i, s"s$i", 100 + i)).toVector
        scanRows(NdjsonReader.source(ndjson, schema, chunkRows = 2), limit) shouldBe
          (1 to limit.toInt.min(7)).map(i => (i, s"s$i", 100 + i)).toVector
    finally
      val _ = Files.deleteIfExists(csv)
      val _ = Files.deleteIfExists(ndjson)
      val _ = Files.deleteIfExists(dir)
  }

  it should "not read a malformed record in a chunk the limit never reaches" in {
    val dir = IoTestSupport.tempDir("scarlet-1020-malformed-limit")
    val csv = dir.resolve("rows.csv")
    val ndjson = dir.resolve("rows.ndjson")
    Files.writeString(csv, "a,b,c\n1,s1,101\n2,s2,102\nx,s3,103\n")
    Files.writeString(
      ndjson,
      "{\"a\":1,\"b\":\"s1\",\"c\":101}\n{\"a\":2,\"b\":\"s2\",\"c\":102}\n{\"a\":\"x\",\"b\":\"s3\",\"c\":103}\n",
    )
    try
      scanRows(CsvReader.source(csv, schema, chunkRows = 2), 2L) shouldBe Vector(
        (1, "s1", 101),
        (2, "s2", 102),
      )
      scanRows(NdjsonReader.source(ndjson, schema, chunkRows = 2), 2L) shouldBe Vector(
        (1, "s1", 101),
        (2, "s2", 102),
      )
      // A malformed record in the first chunk is reported even with a smaller limit,
      // because a chunk is parsed whole before the limit slices it.
      val badFirst = dir.resolve("bad-first.csv")
      Files.writeString(badFirst, "a,b,c\nx,s1,101\n2,s2,102\n")
      val csvError = the[IllegalArgumentException] thrownBy scanRows(
        CsvReader.source(badFirst, schema, chunkRows = 2),
        1L,
      )
      csvError.getMessage should include("line 2")
      val _ = Files.deleteIfExists(badFirst)
    finally
      val _ = Files.deleteIfExists(csv)
      val _ = Files.deleteIfExists(ndjson)
      val _ = Files.deleteIfExists(dir)
  }

  "header-only and empty inputs" should "produce no chunks" in {
    csvChunks("a,b,c\n", 2) shouldBe Vector.empty[Vector[Vector[Cell]]]
    csvChunks("", 2) shouldBe Vector.empty[Vector[Vector[Cell]]]
    ndjsonChunks("", 2) shouldBe Vector.empty[Vector[Vector[Cell]]]
    ndjsonChunks("\n\n", 2) shouldBe Vector.empty[Vector[Vector[Cell]]]
  }

  "chunked reads" should "agree with DuckDB on the same files" in {
    val dir = IoTestSupport.tempDir("scarlet-1020-duckdb")
    val csv = dir.resolve("rows.csv")
    val ndjson = dir.resolve("rows.ndjson")
    Files.writeString(csv, "a,b,c\n1,s1,101\n,s2,\n3,s3,103\n")
    Files.writeString(
      ndjson,
      "{\"a\":1,\"b\":\"s1\",\"c\":101}\n{\"b\":\"s2\"}\n{\"a\":3,\"b\":\"s3\",\"c\":null}\n",
    )
    try
      asStrings(csvChunks(Files.readString(csv), 2).flatten).sortBy(_.mkString) shouldBe duckCsv(
        csv,
      ).sortBy(_.mkString)
      asStrings(ndjsonChunks(Files.readString(ndjson), 2).flatten)
        .sortBy(_.mkString) shouldBe duckNdjson(ndjson).sortBy(_.mkString)
    finally
      val _ = Files.deleteIfExists(csv)
      val _ = Files.deleteIfExists(ndjson)
      val _ = Files.deleteIfExists(dir)
  }
