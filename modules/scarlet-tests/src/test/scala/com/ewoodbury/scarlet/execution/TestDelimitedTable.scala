package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/** Tab- and pipe-separated text loaded into projected wide columns. */
class TestDelimitedTable extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultShufflePartitions = 2,
    spillEnabled = false,
  )
  private val partitions = 2
  private val keepAll = Vector.empty[String]

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(base)

  override def afterEach(): Unit =
    ScarletConf.set(original)
    ()

  "a tab row" should "keep an int, a null int, and a string" in {
    val fields = Vector(
      LoadField("id", LoadKind.Int32),
      LoadField("n", LoadKind.Int32),
      LoadField("name", LoadKind.Utf8),
    )
    cells("7\t\\N\thello", fields, '\t', keepAll) shouldBe List(
      Vector(Cell.Int32(7), Cell.Null, Cell.Utf8("hello")),
    )
  }

  "a pipe row" should "split on the pipe" in {
    val fields = Vector(
      LoadField("id", LoadKind.Int32),
      LoadField("name", LoadKind.Utf8),
    )
    cells("7|hello", fields, '|', keepAll) shouldBe List(
      Vector(Cell.Int32(7), Cell.Utf8("hello")),
    )
  }

  "projection" should "drop one column and reorder the rest" in {
    val fields = Vector(
      LoadField("a", LoadKind.Int32),
      LoadField("b", LoadKind.Int32),
      LoadField("c", LoadKind.Utf8),
    )
    cells("1\t2\tzz", fields, '\t', Vector("c", "a")) shouldBe List(
      Vector(Cell.Utf8("zz"), Cell.Int32(1)),
    )
  }

  "a day" should "store 2013-07-01 as day 15887" in {
    val fields = Vector(LoadField("d", LoadKind.Day))
    cells("2013-07-01", fields, '\t', keepAll) shouldBe List(Vector(Cell.Int32(15887)))
  }

  "an epoch" should "store one second past the epoch" in {
    val fields = Vector(LoadField("t", LoadKind.Epoch))
    cells("1970-01-01 00:00:01\n1970-01-01", fields, '\t', keepAll) shouldBe List(
      Vector(Cell.Int64(1L)),
      Vector(Cell.Int64(0L)),
    )
  }

  "a scaled column" should "store decimal cells at precision 18" in {
    val fields = Vector(LoadField("m", LoadKind.Scaled(2)))
    cells("1.20\n3\n1.2\n-1.20", fields, '\t', keepAll) shouldBe List(
      Vector(Cell.Decimal(18, 2, 120L)),
      Vector(Cell.Decimal(18, 2, 300L)),
      Vector(Cell.Decimal(18, 2, 120L)),
      Vector(Cell.Decimal(18, 2, -120L)),
    )
  }

  it should "refuse a 19th digit" in {
    val fields = Vector(LoadField("m", LoadKind.Scaled(0)))
    val thrown = intercept[IllegalArgumentException] {
      load("1000000000000000000", fields, '\t', keepAll)
    }
    thrown.getMessage.contains("precision") shouldBe true
  }

  "an empty field" should "be an empty string for text and null for an int" in {
    val fields = Vector(
      LoadField("n", LoadKind.Int32),
      LoadField("s", LoadKind.Utf8),
    )
    cells("\t\n\\N\t\\N", fields, '\t', keepAll) shouldBe List(
      Vector(Cell.Null, Cell.Utf8("")),
      Vector(Cell.Null, Cell.Null),
    )
  }

  "a bool and a float" should "read 0, 1, a finite double, and a long" in {
    val fields = Vector(
      LoadField("b", LoadKind.Bool),
      LoadField("x", LoadKind.Float64),
      LoadField("n", LoadKind.Int64),
    )
    cells("1\t2.5\t-4\n0\t\\N\t0", fields, '\t', keepAll) shouldBe List(
      Vector(Cell.Bool(true), Cell.Float64(2.5), Cell.Int64(-4L)),
      Vector(Cell.Bool(false), Cell.Null, Cell.Int64(0L)),
    )
  }

  "a bad date" should "throw" in {
    val fields = Vector(LoadField("d", LoadKind.Day))
    val thrown = intercept[IllegalArgumentException] {
      load("2013-07-01 00:00:00", fields, '\t', keepAll)
    }
    val message = thrown.getMessage
    val namesTheDate = message.contains("not a date") || message.contains("2013-07-01 00:00:00")
    namesTheDate shouldBe true
  }

  "a short row" should "name its line" in {
    val fields = Vector(
      LoadField("a", LoadKind.Int32),
      LoadField("b", LoadKind.Int32),
      LoadField("c", LoadKind.Int32),
    )
    val thrown = intercept[IllegalArgumentException] {
      load("8\t9\t7\n6", fields, '\t', keepAll)
    }
    thrown.getMessage.contains("2") shouldBe true
  }

  "a file" should "load the same rows as the text" in {
    val fields = Vector(
      LoadField("id", LoadKind.Int32),
      LoadField("name", LoadKind.Utf8),
    )
    val path = java.nio.file.Files.createTempFile("scarlet-load", ".tsv")
    try
      java.nio.file.Files.writeString(path, "7\thello\n")
      val table = DelimitedTable.readFile(path.toString, fields, '\t', keepAll, partitions)
      table.collect().toList.map(_.cells) shouldBe List(
        Vector(Cell.Int32(7), Cell.Utf8("hello")),
      )
    finally
      java.nio.file.Files.deleteIfExists(path)
      ()
  }

  "a chunked read" should "match a default read when a line and a CR span a chunk" in {
    val fields = Vector(
      LoadField("id", LoadKind.Int32),
      LoadField("name", LoadKind.Utf8),
    )
    val longName = "x" * 40
    val text = s"7\thello\r\n8\t$longName\n9\tlast"
    val expected = cells(text, fields, '\t', keepAll)
    expected shouldBe List(
      Vector(Cell.Int32(7), Cell.Utf8("hello")),
      Vector(Cell.Int32(8), Cell.Utf8(longName)),
      Vector(Cell.Int32(9), Cell.Utf8("last")),
    )
    (1 to 9).foreach { chunk =>
      DelimitedTable
        .read(text, fields, '\t', keepAll, partitions, chunk)
        .collect()
        .toList
        .map(_.cells) shouldBe expected
    }
  }

  "a chunked file" should "match the in-memory read" in {
    val fields = Vector(
      LoadField("id", LoadKind.Int32),
      LoadField("name", LoadKind.Utf8),
    )
    val text = "7\thello\r\n8\t" + ("y" * 30) + "\n"
    val path = java.nio.file.Files.createTempFile("scarlet-load-chunk", ".tsv")
    try
      java.nio.file.Files.writeString(path, text)
      val fromFile =
        DelimitedTable.readFile(path.toString, fields, '\t', keepAll, partitions, 5)
      fromFile.collect().toList.map(_.cells) shouldBe cells(text, fields, '\t', keepAll)
    finally
      java.nio.file.Files.deleteIfExists(path)
      ()
  }

  "an empty file" should "return no rows" in {
    val fields = Vector(LoadField("id", LoadKind.Int32))
    val path = java.nio.file.Files.createTempFile("scarlet-load-empty", ".tsv")
    try
      java.nio.file.Files.writeString(path, "")
      DelimitedTable
        .readFile(path.toString, fields, '\t', keepAll, partitions)
        .collect()
        .toList shouldBe List.empty[WideRow]
      load("", fields, '\t', keepAll).collect().toList shouldBe List.empty[WideRow]
    finally
      java.nio.file.Files.deleteIfExists(path)
      ()
  }

  "a missing file" should "name the path" in {
    val fields = Vector(LoadField("id", LoadKind.Int32))
    val missing = "/tmp/scarlet-no-such-load-file.tsv"
    val thrown = intercept[java.io.FileNotFoundException] {
      DelimitedTable.readFile(missing, fields, '\t', keepAll, partitions)
    }
    thrown.getMessage.contains("scarlet-no-such-load-file") shouldBe true
  }

  "a trailing delimiter" should "drop one empty field" in {
    val fields = Vector(
      LoadField("id", LoadKind.Int32),
      LoadField("name", LoadKind.Utf8),
    )
    cells("7|hello|", fields, '|', keepAll) shouldBe List(
      Vector(Cell.Int32(7), Cell.Utf8("hello")),
    )
    cells("7||", fields, '|', keepAll) shouldBe List(
      Vector(Cell.Int32(7), Cell.Utf8("")),
    )
  }

  "an extra field" should "name the width" in {
    val fields = Vector(
      LoadField("id", LoadKind.Int32),
      LoadField("name", LoadKind.Utf8),
    )
    val thrown = intercept[IllegalArgumentException] {
      load("7|hello|x", fields, '|', keepAll)
    }
    thrown.getMessage.contains("3") shouldBe true
  }

  "count" should "equal the row count" in {
    val fields = Vector(LoadField("id", LoadKind.Int32))
    val table = load("1\n2\n3\n", fields, '\t', keepAll)
    table.count() shouldBe 3L
    table.collect().toList.map(_.cells) shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
  }

  private def load(
      text: String,
      fields: Vector[LoadField],
      delimiter: Char,
      keep: Vector[String],
  ): DistCollection[WideRow] =
    DelimitedTable.read(text, fields, delimiter, keep, partitions)

  private def cells(
      text: String,
      fields: Vector[LoadField],
      delimiter: Char,
      keep: Vector[String],
  ): List[Vector[Cell]] =
    load(text, fields, delimiter, keep).collect().toList.map(_.cells)
