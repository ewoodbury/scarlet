package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, File}
import java.nio.file.Files
import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/**
 * Assignment 1359: CSV quoting edge cases, both directions. DuckDB `COPY ... TO ... (FORMAT csv,
 * HEADER)` writes the edge cases; Scarlet reads the file with `readWithBuffer` (default and
 * 16-byte buffers) and DuckDB reads the same file with typed `read_csv`. Then Scarlet's
 * `CsvWriter` writes the same rows and DuckDB reads them back. Sorted comparison, since DuckDB's
 * parallel CSV scan does not preserve file order.
 */
final class TestCsvQuotingDuckDb1359 extends AnyFlatSpec with Matchers:

  private val schema = Vector(ColumnField("a", ColumnKind.Utf8), ColumnField("b", ColumnKind.Utf8))

  private val longField = "x" * 70000

  private val rows: Vector[Vector[Cell]] = Vector(
    Vector(Cell.Utf8("x,y"), Cell.Utf8("plain")),
    Vector(Cell.Utf8("he said \"hi\""), Cell.Utf8("q")),
    Vector(Cell.Utf8("line1\nline2"), Cell.Utf8("lf")),
    Vector(Cell.Utf8("line1\r\nline2"), Cell.Utf8("crlf")),
    Vector(Cell.Utf8(""), Cell.Utf8("empty")),
    Vector(Cell.Null, Cell.Utf8("null-a")),
    Vector(Cell.Utf8("a"), Cell.Null),
    Vector(Cell.Utf8("  padded  "), Cell.Utf8(" leading")),
    Vector(Cell.Utf8("héllo wörld ☃"), Cell.Utf8("unicode")),
    Vector(Cell.Utf8(longField), Cell.Utf8("long")),
    Vector(Cell.Utf8("last"), Cell.Utf8("no-newline-check")),
  )

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def toObject(cell: Cell): Object = cell match
    case Cell.Utf8(text) => text
    case Cell.Null => null
    case other => throw new IllegalStateException(s"unexpected $other")

  private def duckWrite: Array[Byte] =
    Class.forName("org.duckdb.DuckDBDriver")
    val file = File.createTempFile("csv1359", ".csv")
    try
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val statement = connection.createStatement()
        statement.execute("create table t(a varchar, b varchar)")
        rows.foreach { row =>
          val first = row.lift(0).getOrElse(throw new IllegalStateException("bad row"))
          val second = row.lift(1).getOrElse(throw new IllegalStateException("bad row"))
          val ps = connection.prepareStatement("insert into t values (?, ?)")
          try
            ps.setObject(1, toObject(first))
            ps.setObject(2, toObject(second))
            ps.executeUpdate()
          finally ps.close()
        }
        statement.execute(s"copy t to '${file.getAbsolutePath}' (format csv, header)")
      finally connection.close()
      Files.readAllBytes(file.toPath)
    finally file.delete()

  private def scarlet(bytes: Array[Byte], buffer: Int = 65536): List[Vector[Cell]] =
    CsvReader
      .readWithBuffer(new ByteArrayInputStream(bytes), schema, 1, ',', true, None, buffer)
      .collect()
      .map(_.cells)
      .toList

  private def duck(bytes: Array[Byte]): List[Vector[Cell]] =
    val file = File.createTempFile("csv1359-read", ".csv")
    try
      Files.write(file.toPath, bytes)
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val statement = connection.createStatement()
        val rs = statement.executeQuery(
          s"select * from read_csv('${file.getAbsolutePath}', header = true, sample_size = -1, " +
            "columns = {'a': 'VARCHAR', 'b': 'VARCHAR'}) order by 1, 2",
        )
        def loop(): List[Vector[Cell]] =
          if rs.next() then
            Vector(
              if rs.getObject(1) == null then Cell.Null else Cell.Utf8(rs.getString(1)),
              if rs.getObject(2) == null then Cell.Null else Cell.Utf8(rs.getString(2)),
            ) :: loop()
          else List.empty
        loop().reverse
      finally connection.close()
    finally file.delete()

  private def agree(bytes: Array[Byte]): Unit =
    scarlet(bytes).sortBy(_.toString) shouldBe duck(bytes).sortBy(_.toString)
    scarlet(bytes, 16).sortBy(_.toString) shouldBe duck(bytes).sortBy(_.toString)

  "DuckDB-written quoting edge cases" should "match DuckDB" in {
    agree(duckWrite)
  }

  "DuckDB-written file without a final newline" should "match DuckDB" in {
    val bytes = duckWrite
    val stripped = if bytes.lastOption.contains('\n'.toByte) then bytes.dropRight(1) else bytes
    agree(stripped)
  }

  private def firstText(cell: Cell): String = cell match
    case Cell.Utf8(text) => text
    case Cell.Null => ""
    case other => throw new IllegalStateException(s"unexpected $other")

  private def firstPresent(cell: Cell): Boolean = cell match
    case Cell.Null => false
    case _ => true

  "Scarlet-written rows" should "read back in DuckDB" in {
    val (aValues, bValues, aPresent, bPresent) = rows.foldLeft(
      (Vector.empty[String], Vector.empty[String], Vector.empty[Boolean], Vector.empty[Boolean]),
    ) { (acc, row) =>
      val first = row.lift(0).getOrElse(throw new IllegalStateException("bad row"))
      val second = row.lift(1).getOrElse(throw new IllegalStateException("bad row"))
      (
        acc._1 :+ firstText(first),
        acc._2 :+ firstText(second),
        acc._3 :+ firstPresent(first),
        acc._4 :+ firstPresent(second),
      )
    }
    val dataset = Dataset.fromColumns(
      Vector(
        Column.nullableUtf8("a", aValues.toArray, aPresent.toArray),
        Column.nullableUtf8("b", bValues.toArray, bPresent.toArray),
      ),
    )
    val file = File.createTempFile("csv1359-write", ".csv")
    try
      CsvWriter.write(dataset, file.toPath)
      // The empty string writes as the empty field, like a NULL (see 1157/1193), so DuckDB's
      // default nullstr reads it back as NULL; every other row round-trips exactly.
      val expected = rows.map {
        case Vector(Cell.Utf8(""), second) => Vector(Cell.Null, second)
        case other => other
      }
      duck(Files.readAllBytes(file.toPath)).sortBy(_.toString) shouldBe
        expected.sortBy(_.toString)
    finally file.delete()
  }
