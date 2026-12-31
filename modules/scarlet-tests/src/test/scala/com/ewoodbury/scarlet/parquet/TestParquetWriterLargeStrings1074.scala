package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1074: Scarlet's Parquet writer on string columns — a value larger than a dictionary
 * page, many empty strings, repeated values, NULLs and a non-ASCII value — read back cell for cell
 * by Scarlet and by DuckDB's `read_parquet`, including filters, `length` and `GROUP BY`, and a
 * 21,000-row chunk that spills past the writer's single-page threshold into PLAIN pages.
 */
class TestParquetWriterLargeStrings1074 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val large = ("ab" * 1500).mkString // 3000 chars, one value well past a page
  private val medium = "m" * 200

  // id, string, present. Row 1 the large value, 2-4 repeated, 5-7 empty, 8-9 null,
  // 10 medium, 11-12 non-ASCII / repeated medium.
  private val values = Array(
    large,
    "alpha",
    "alpha",
    "alpha",
    "",
    "",
    "",
    "dropped",
    "dropped",
    medium,
    "éclair",
    medium,
  )
  private val present = Array(
    true, true, true, true, true, true, true, false, false, true, true, true,
  )

  private val schema =
    Vector(ColumnField("id", ColumnKind.Int32), ColumnField("s", ColumnKind.Utf8))

  private def fixture: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", (1 to 12).toArray),
      WideInput.nullableStrings("s", values, present),
    ),
    1,
  )

  private def expectedCells: Vector[Vector[Cell]] =
    (1 to 12).toVector.map { i =>
      Vector(Cell.Int32(i), if present(i - 1) then Cell.Utf8(values(i - 1)) else Cell.Null)
    }

  "a large, repeated and empty-string file" should "read back cell for cell in Scarlet" in {
    withFile { path =>
      ParquetWriter.write(fixture, path, rowGroupRows = 4)
      cellsOf(ParquetReader.read(path, schema)) shouldBe expectedCells
    }
  }

  it should "read back cell for cell in DuckDB" in {
    withFile { path =>
      ParquetWriter.write(fixture, path, rowGroupRows = 4)
      withQuery(s"SELECT id, s FROM read_parquet('$path') ORDER BY id") { rows =>
        rows shouldBe (1 to 12).toVector.map { i =>
          Vector(Some(i.toString), if present(i - 1) then Some(values(i - 1)) else None)
        }
      }
    }
  }

  it should "agree with DuckDB on counts, distinct values and total length" in {
    withFile { path =>
      ParquetWriter.write(fixture, path, rowGroupRows = 4)
      withQuery(
        s"""SELECT count(*)::BIGINT, count(s)::BIGINT, count(DISTINCT s)::BIGINT,
           |       sum(length(s))::BIGINT
           |FROM read_parquet('$path')""".stripMargin,
      ) { rows =>
        val nonNullLengths = present.zip(values).collect { case (true, s) => s.length }.sum.toLong
        rows shouldBe Vector(
          Vector(Some("12"), Some("10"), Some("5"), Some(nonNullLengths.toString)),
        )
      }
    }
  }

  it should "agree with DuckDB on group counts by value" in {
    withFile { path =>
      ParquetWriter.write(fixture, path, rowGroupRows = 4)
      withQuery(
        s"""SELECT s, count(*)::BIGINT FROM read_parquet('$path') GROUP BY s""".stripMargin,
      ) { rows =>
        val counts = present.zip(values).collect { case (true, s) => s }.groupBy(identity).map {
          case (s, xs) => (s, xs.length.toLong)
        }
        val expected = counts.map { case (s, n) => Vector(Some(s), Some(n.toString)) }.toSet +
          Vector(None, Some("2")) // the two nulls form their own group
        rows.toSet shouldBe expected
      }
    }
  }

  it should "agree with DuckDB on length and equality filters" in {
    withFile { path =>
      ParquetWriter.write(fixture, path, rowGroupRows = 4)
      withQuery(
        s"SELECT id FROM read_parquet('$path') WHERE length(s) > 1000 ORDER BY id",
      ) { rows => rows shouldBe Vector(Vector(Some("1"))) }
      withQuery(s"SELECT id FROM read_parquet('$path') WHERE s = '' ORDER BY id") { rows =>
        rows shouldBe Vector(Vector(Some("5")), Vector(Some("6")), Vector(Some("7")))
      }
      withQuery(s"SELECT id FROM read_parquet('$path') WHERE s IS NULL ORDER BY id") { rows =>
        rows shouldBe Vector(Vector(Some("8")), Vector(Some("9")))
      }
      withQuery(s"SELECT length(s) FROM read_parquet('$path') WHERE id = 11") { rows =>
        rows shouldBe Vector(Vector(Some("6"))) // "éclair": characters, not bytes
      }
    }
  }

  it should "answer length, filter and group-by queries through Scarlet's scan path" in {
    withFile { path =>
      ParquetWriter.write(fixture, path, rowGroupRows = 4)
      val input = Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))
      scan("select id, length(s) from t order by id", input) shouldBe (1 to 12).toVector.map { i =>
        Vector(
          Cell.Int32(i),
          if present(i - 1) then Cell.Int32(values(i - 1).length) else Cell.Null,
        )
      }
      scan("select id from t where s = 'alpha' order by id", input) shouldBe
        Vector(Vector(Cell.Int32(2)), Vector(Cell.Int32(3)), Vector(Cell.Int32(4)))
      scan("select s, count(*) from t group by s order by 1", input).toSet shouldBe
        (present
          .zip(values)
          .collect { case (true, s) => s }
          .groupBy(identity)
          .map { case (s, xs) =>
            Vector(Cell.Utf8(s), Cell.Int64(xs.length.toLong))
          }
          .toSet + Vector(Cell.Null, Cell.Int64(2L)))
    }
  }

  "a 21,000-row file" should "spill into PLAIN pages and still agree with DuckDB" in {
    withFile { path =>
      val n = 21000
      val tags = Array("red", "green", "blue", "amber")
      val data = DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", (1 to n).toArray),
          WideInput.strings("tag", Array.tabulate(n)(i => tags(i % tags.length))),
        ),
        1,
      )
      ParquetWriter.write(data, path, rowGroupRows = 65536)
      val readBack = cellsOf(
        ParquetReader.read(
          path,
          Vector(ColumnField("id", ColumnKind.Int32), ColumnField("tag", ColumnKind.Utf8)),
        ),
      )
      readBack.size shouldBe n
      readBack.headOption shouldBe Some(Vector(Cell.Int32(1), Cell.Utf8("red")))
      readBack.lastOption shouldBe Some(
        Vector(Cell.Int32(n), Cell.Utf8(tags((n - 1) % tags.length))),
      )
      withQuery(
        s"""SELECT tag, count(*)::BIGINT FROM read_parquet('$path') GROUP BY tag ORDER BY tag""".stripMargin,
      ) { rows =>
        rows shouldBe tags.toVector
          .sortBy(identity)
          .map(tag => Vector(Some(tag), Some(countOf(tag, n, tags).toString)))
      }
    }
  }

  private def countOf(tag: String, n: Int, tags: Array[String]): Int =
    (0 until n).count(i => tags(i % tags.length) == tag)

  "a zero-row file" should "write a valid empty file with a known schema" in {
    withFile { path =>
      val data = DatasetPlans.ofColumns(
        Vector(WideInput.ints("id", Array.empty), WideInput.strings("s", Array.empty)),
        1,
      )
      ParquetWriter.write(data, path)
      cellsOf(ParquetReader.read(path, schema)) shouldBe Vector.empty[Vector[Cell]]
      withQuery(s"SELECT count(*)::BIGINT FROM read_parquet('$path')") { rows =>
        rows shouldBe Vector(Vector(Some("0")))
      }
    }
  }

  // ----- helpers -----

  private def cellsOf(collection: Dataset[Row]): Vector[Vector[Cell]] =
    collection.collect().map(_.cells).toVector

  private def scan(sql: String, input: Map[String, Dataset[Row]]): Vector[Vector[Cell]] =
    Sql.run(sql, input) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells).toVector
      case other => fail(s"expected rows, got $other")

  private def withFile(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-large-strings")
    val file = dir.resolve("data.parquet")
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  private def withQuery(sql: String)(body: Vector[Vector[Option[String]]] => Unit): Unit =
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
        body(loop(Vector.empty))
      finally result.close()
      statement.close()
    finally connection.close()
