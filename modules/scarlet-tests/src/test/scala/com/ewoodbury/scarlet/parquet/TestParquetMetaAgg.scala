package com.ewoodbury.scarlet.parquet

import java.io.{ByteArrayOutputStream, RandomAccessFile}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Measure, WideFields}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Footer aggregates skip page decode for an exact unfiltered count, count of a non-float column,
 * and global min, max, and present. A float count, a filter, a join, a grouped key, and a sum
 * still decode. A pure substring `LIKE` skips a dictionary-only group whose entries cannot match.
 */
class TestParquetMetaAgg extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ParquetPages.reset()

  private val gaps = Array(true, true, false, false, true, true)
  private val textSchema = Vector(ColumnField("s", ColumnKind.Utf8))

  "footer counts" should "skip decode for count star and a non-float count" in {
    withFile { path =>
      val columns = sample()
      write(columns, path, 2)
      val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(path, sampleSchema)))
      val memory = Dataset.fromColumns(columns)
      List(
        "select count(*) from t",
        "select count(id) from t",
        "select count(name) from t",
        "select count(day) from t",
        "select count(moment) from t",
        "select count(amount) from t",
        "select count(bin) from t",
        "select count(uid) from t",
        "select count(*) from t where id is not null",
        "select count(*) from t where name is not null",
        "select min(id) from t",
        "select max(id) from t",
      ).foreach { sql =>
        ParquetPages.reset()
        scalar(Sql.run(sql, tables)) shouldBe scalar(Sql.run(sql, Map("t" -> memory)))
        ParquetPages.count shouldBe 0
      }
      List(
        "select count(score) from t",
        "select count(*) from t where id is null",
        "select count(*) from t where id > 0",
        "select count(*) from t where name like '%caf%'",
        "select sum(id) from t",
        "select count(distinct id) from t",
      ).foreach { sql =>
        ParquetPages.reset()
        scalar(Sql.run(sql, tables)) shouldBe scalar(Sql.run(sql, Map("t" -> memory)))
        ParquetPages.count should be > 0
      }
    }
  }

  "footer min and max" should "match an in-memory group and skip decode" in {
    withFile { path =>
      val columns = sample()
      write(columns, path, 2)
      val source = ParquetReader.source(path, sampleSchema)
      List(0, 1, 2, 3, 4).foreach { ordinal =>
        val measures = Vector(Measure.Min(ordinal), Measure.Max(ordinal), Measure.Present(ordinal))
        val (cells, pages) = grouped(source, Vector.empty, measures)
        cells shouldBe memoryGrouped(columns, Vector.empty, measures)
        pages shouldBe 0
      }
      ParquetPages.reset()
      val mins = Dataset
        .fromSource(source)
        .groupColumns(Vector.empty[Int], Vector(Measure.Min(0), Measure.Max(0)))
      mins.count() shouldBe 1L
      ParquetPages.count shouldBe 0
      val summed = Vector(Measure.Sum(0))
      val (sumCells, sumPages) = grouped(source, Vector.empty, summed)
      sumCells shouldBe memoryGrouped(columns, Vector.empty, summed)
      sumPages should be > 0
      val distinct = Vector(Measure.Distinct(0))
      val (distinctCells, distinctPages) = grouped(source, Vector.empty, distinct)
      distinctCells shouldBe memoryGrouped(columns, Vector.empty, distinct)
      distinctPages should be > 0
      val keyed = Vector(Measure.Min(1))
      val (keyedCells, keyedPages) = grouped(source, Vector(0), keyed)
      keyedCells shouldBe memoryGrouped(columns, Vector(0), keyed)
      keyedPages should be > 0
    }
    withFile { path =>
      val scores = Array(1.5, -0.0, 2.0, -4.0)
      val columns = Vector(Column.nullableFloat64("score", scores, Array(true, true, false, true)))
      val fields = Vector(ColumnField("score", ColumnKind.Float64))
      write(columns, path, 2)
      val source = ParquetReader.source(path, fields)
      val measures = Vector(Measure.Min(0), Measure.Max(0))
      val (cells, pages) = grouped(source, Vector.empty, measures)
      cells shouldBe memoryGrouped(columns, Vector.empty, measures)
      pages should be > 0
    }
  }

  it should "decode a projection, a join, a group, and a set input limit" in {
    withFiles(2) { paths =>
      val leftPath = paths.lift(0).getOrElse(fail("missing left file"))
      val rightPath = paths.lift(1).getOrElse(fail("missing right file"))
      val columns = sample()
      write(columns, leftPath, 2)
      val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(leftPath, sampleSchema)))
      ParquetPages.reset()
      cellsOf(Sql.run("select id from t", tables)).length shouldBe 6
      ParquetPages.count should be > 0
      ParquetPages.reset()
      val groupedSql = "select id, count(*) as c from t group by id order by id"
      cellsOf(Sql.run(groupedSql, tables)) shouldBe cellsOf(
        Sql.run(groupedSql, Map("t" -> Dataset.fromColumns(columns))),
      )
      ParquetPages.count should be > 0
      val idSchema = Vector(ColumnField("id", ColumnKind.Int32))
      write(Vector(Column.int32("id", Array(1, 2, 3, 4, 5))), rightPath, 2)
      val limited = Map("t" -> Dataset.fromSource(ParquetReader.source(rightPath, idSchema)))
      val low = QueryOptions(maxInputRows = Some(2L))
      intercept[RowLimitExceededException] {
        val _ = scalar(Sql.run("select count(*) from t", limited, Seq.empty, low))
      }
      ParquetPages.reset()
      val high = QueryOptions(maxInputRows = Some(100L))
      scalar(Sql.run("select count(*) from t", limited, Seq.empty, high)) shouldBe 5L
      ParquetPages.count should be > 0
      write(Vector(Column.int32("id", Array(1, 2, 3))), leftPath, 2)
      write(Vector(Column.int32("id", Array(2, 3, 4))), rightPath, 2)
      val joined = Map(
        "t" -> Dataset.fromSource(ParquetReader.source(leftPath, idSchema)),
        "u" -> Dataset.fromSource(ParquetReader.source(rightPath, idSchema)),
      )
      ParquetPages.reset()
      scalar(Sql.run("select count(*) from t join u on t.id = u.id", joined)) shouldBe 2L
      ParquetPages.count should be > 0
    }
  }

  "an empty parquet footer" should "count zero rows" in {
    withFile { path =>
      writeEmpty(path)
      val source = ParquetReader.source(path, Vector(ColumnField("id", ColumnKind.Int32)))
      ParquetPages.reset()
      Dataset.fromSource(source).count() shouldBe 0L
      ParquetPages.count shouldBe 0
      val (cells, pages) = grouped(source, Vector.empty, Vector(Measure.Min(0), Measure.Max(0)))
      cells shouldBe Vector(Vector(Cell.Int64(0L), Cell.Null, Cell.Null))
      pages shouldBe 0
    }
  }

  "row-group statistics" should "decline when the bound is not an exact engine value" in {
    val leaf = intLeaf("id")
    val field = ColumnField("id", ColumnKind.Int32)
    val minBytes = Array[Byte](0xff.toByte, 0xff.toByte, 0xff.toByte, 0xff.toByte)
    val maxBytes = Array[Byte](2, 0, 0, 0)
    val truncated = stats(Some(0L), Some(minBytes), Some(maxBytes), minExact = false)
    extremum(leaf, field, Vector(group(2L, truncated)), Vector.empty, least = true) shouldBe
      Option.empty[Cell]
    extremum(leaf, field, Vector(group(2L, truncated)), Vector.empty, least = false) shouldBe
      Some(Cell.Int32(2))
    val missing = ParquetMeta.ColumnChunkMeta(
      ParquetFormat.TypeInt32,
      ParquetFormat.Uncompressed,
      2L,
      1L,
      1L,
      0L,
      None,
      None,
    )
    extremum(
      leaf,
      field,
      Vector(ParquetMeta.RowGroupMeta(2L, Vector(missing))),
      Vector.empty,
      least = true,
    ) shouldBe Option.empty[Cell]
    val negative = stats(Some(-1L), Some(maxBytes), Some(maxBytes))
    extremum(leaf, field, Vector(group(2L, negative)), Vector.empty, least = true) shouldBe
      Option.empty[Cell]
    val over = stats(Some(3L), Some(maxBytes), Some(maxBytes))
    extremum(leaf, field, Vector(group(2L, over)), Vector.empty, least = false) shouldBe
      Option.empty[Cell]
    val allNull = stats(Some(2L), None, None)
    extremum(leaf, field, Vector(group(2L, allNull)), Vector.empty, least = true) shouldBe
      Some(Cell.Null)
    val low = leInt(-2)
    val high = leInt(5)
    val merged = Vector(
      group(1L, stats(Some(0L), Some(high), Some(high))),
      group(1L, stats(Some(0L), Some(low), Some(low))),
    )
    extremum(leaf, field, merged, Vector.empty, least = true) shouldBe Some(Cell.Int32(-2))
    extremum(leaf, field, merged, Vector.empty, least = false) shouldBe Some(Cell.Int32(5))
    val textLeaf = utf8Leaf("s")
    val textField = ColumnField("s", ColumnKind.Utf8)
    val raw = "m".getBytes(StandardCharsets.UTF_8)
    val unordered = stats(Some(0L), Some(raw), Some(raw), minIsValue = false, maxIsValue = false)
    extremum(
      textLeaf,
      textField,
      Vector(group(1L, unordered)),
      Vector.empty,
      least = true,
    ) shouldBe
      Option.empty[Cell]
    extremum(
      textLeaf,
      textField,
      Vector(group(1L, unordered)),
      Vector(true),
      least = true,
    ) shouldBe
      Some(Cell.Utf8("m"))
    val broken = Array[Byte](0xff.toByte)
    val invalid = stats(Some(0L), Some(broken), Some(broken))
    extremum(textLeaf, textField, Vector(group(1L, invalid)), Vector(true), least = false) shouldBe
      Option.empty[Cell]
    extremum(leaf, field, Vector.empty, Vector.empty, least = true) shouldBe Some(Cell.Null)
  }

  "dictionary substring like" should "skip a group whose entries cannot match" in {
    withFile { path =>
      writeParquet(
        path,
        Vector(
          Vector(dictValues(Vector(Some("alpha"), Some("beta"), None))),
          Vector(dictValues(Vector(Some("needle"), Some("alpha")))),
        ),
      )
      val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(path, textSchema)))
      ParquetPages.reset()
      cellsOf(Sql.run("select s from t where s like '%needle%'", tables)) shouldBe
        Vector(Vector(Cell.Utf8("needle")))
      ParquetPages.count should be > 0
      ParquetPages.reset()
      cellsOf(Sql.run("select s from t where s like '%zzz%'", tables)) shouldBe
        Vector.empty[Vector[Cell]]
      ParquetPages.count shouldBe 0
      ParquetPages.reset()
      cellsOf(Sql.run("select s from t where s ilike '%NEEDLE%'", tables)) shouldBe
        Vector(Vector(Cell.Utf8("needle")))
      ParquetPages.count should be > 0
    }
  }

  it should "keep not-like null semantics and a literal backslash" in {
    withFile { path =>
      writeParquet(
        path,
        Vector(Vector(dictValues(Vector(Some("alpha"), Some("beta"), None)))),
      )
      val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(path, textSchema)))
      ParquetPages.reset()
      // A leading-wildcard NOT LIKE is gated out of scan pushdown (519): the scan reads the
      // pages and the post-scan filter drops every row, so the result is empty but pages decode.
      cellsOf(Sql.run("select s from t where s not like '%a%'", tables)) shouldBe
        Vector.empty[Vector[Cell]]
      ParquetPages.count should be > 0
      ParquetPages.reset()
      cellsOf(Sql.run("select s from t where s not like '%zzz%'", tables)) shouldBe Vector(
        Vector(Cell.Utf8("alpha")),
        Vector(Cell.Utf8("beta")),
      )
      ParquetPages.count should be > 0
      ParquetPages.reset()
      cellsOf(Sql.run("select s from t where s like '%%'", tables)) shouldBe Vector(
        Vector(Cell.Utf8("alpha")),
        Vector(Cell.Utf8("beta")),
      )
      ParquetPages.count should be > 0
    }
    withFile { path =>
      writeParquet(
        path,
        Vector(Vector(dictValues(Vector(Some("a\\b"), Some("ab"), Some("foo"), Some("bar"))))),
      )
      val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(path, textSchema)))
      ParquetPages.reset()
      cellsOf(Sql.run("select s from t where s like '%a\\b%'", tables)) shouldBe Vector(
        Vector(Cell.Utf8("a\\b")),
      )
      cellsOf(Sql.run("select s from t where s like '%f%o%'", tables)) shouldBe Vector(
        Vector(Cell.Utf8("foo")),
      )
      cellsOf(Sql.run("select s from t where s like 'foo%'", tables)) shouldBe Vector(
        Vector(Cell.Utf8("foo")),
      )
      ParquetPages.count should be > 0
      ParquetPages.reset()
      cellsOf(Sql.run("select s from t where s like '%café%'", tables)) shouldBe
        Vector.empty[Vector[Cell]]
    }
    withFile { path =>
      writeParquet(
        path,
        Vector(Vector(dictValues(Vector(Some("café"), Some("naive"))))),
      )
      val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(path, textSchema)))
      cellsOf(Sql.run("select s from t where s like '%fé%'", tables)) shouldBe Vector(
        Vector(Cell.Utf8("café")),
      )
    }
  }

  it should "read a plain page inside a mixed chunk and skip a corrupt unmatched group" in {
    withFile { path =>
      val dictionary = Vector("alpha", "beta")
      val pages = Vector(
        utf8DictDataPage(Array(0, 1), dictionary.length),
        utf8PlainDataPage(Array(Some("target"), None)),
      )
      writeParquet(
        path,
        Vector(
          Vector(RawChunk("s", Some(utf8DictPage(dictionary)), pages, 4)),
        ),
      )
      val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(path, textSchema)))
      ParquetPages.reset()
      cellsOf(Sql.run("select s from t where s like '%target%'", tables)) shouldBe Vector(
        Vector(Cell.Utf8("target")),
      )
      ParquetPages.count should be > 0
      ParquetPages.reset()
      cellsOf(Sql.run("select s from t where s like '%alpha%'", tables)) shouldBe Vector(
        Vector(Cell.Utf8("alpha")),
      )
    }
    withFile { path =>
      writeParquet(
        path,
        Vector(
          Vector(dictValues(Vector(Some("alpha"), Some("alpha")))),
          Vector(dictValues(Vector(Some("needle"), Some("needle")))),
        ),
      )
      corruptPayload(path, 0)
      val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(path, textSchema)))
      cellsOf(Sql.run("select s from t where s like '%needle%'", tables)) shouldBe Vector(
        Vector(Cell.Utf8("needle")),
        Vector(Cell.Utf8("needle")),
      )
    }
  }

  "footer min and max projections" should "match in-memory rows for exact kinds" in {
    withFile { path =>
      val columns = Vector(
        Column.nullableInt32("id", Array(-5, 10, 0, 0, -1, 3), gaps),
        Column.nullableInt64("big", Array(-9L, 7L, 0L, 0L, 4L, -2L), gaps),
        Column.nullableUtf8("name", Array("cafe", "café", "", "", "b", ""), gaps),
        Column.nullableDate("day", Array(-1, 0, 0, 0, 5, 2), gaps),
        Column.nullableTimestamp("moment", Array(-1000L, 0L, 0L, 0L, 50L, 7L), gaps),
        Column.nullableDecimal("amount", 6, 2, Array(-150L, 20L, 0L, 0L, 250L, 0L), gaps),
      )
      val schema = Vector(
        ColumnField("id", ColumnKind.Int32),
        ColumnField("big", ColumnKind.Int64),
        ColumnField("name", ColumnKind.Utf8),
        ColumnField("day", ColumnKind.Date),
        ColumnField("moment", ColumnKind.Timestamp),
        ColumnField("amount", ColumnKind.Decimal(6, 2)),
      )
      write(columns, path, 2)
      val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))
      val memory = Map("t" -> Dataset.fromColumns(columns))
      List(
        "select min(id), max(id) from t",
        "select min(id) as lo, max(id) as hi from t",
        "select min(big), max(big), count(*) from t",
        "select count(*), min(big), max(big) from t",
        "select min(name), max(name) from t",
        "select min(day), max(day), count(*) from t",
        "select max(moment), min(moment), count(*) from t",
        "select min(amount), max(amount) from t",
        "select count(*), max(day), min(day), max(moment), min(moment) from t",
      ).foreach { sql =>
        ParquetPages.reset()
        val actual = Sql.run(sql, tables)
        val pages = ParquetPages.count
        val expected = Sql.run(sql, memory)
        cellsOf(actual) shouldBe cellsOf(expected)
        fieldsOf(actual) shouldBe fieldsOf(expected)
        pages shouldBe 0
      }
      List("select min(id) from t", "select max(big) from t").foreach { sql =>
        ParquetPages.reset()
        scalar(Sql.run(sql, tables)) shouldBe scalar(Sql.run(sql, memory))
        ParquetPages.count shouldBe 0
      }
    }
  }

  it should "handle empty files and all-null columns" in {
    withFile { path =>
      writeEmpty(path)
      val source = ParquetReader.source(path, Vector(ColumnField("id", ColumnKind.Int32)))
      ParquetPages.reset()
      cellsOf(
        Sql.run("select min(id), max(id), count(*) from t", Map("t" -> Dataset.fromSource(source))),
      ) shouldBe
        Vector(Vector(Cell.Null, Cell.Null, Cell.Int64(0L)))
      ParquetPages.count shouldBe 0
    }
    withFile { path =>
      val columns = Vector(
        Column.nullableInt32("id", Array(0, 0, 0), Array(false, false, false)),
        Column.nullableUtf8("name", Array("", "", ""), Array(false, false, false)),
      )
      val schema = Vector(
        ColumnField("id", ColumnKind.Int32),
        ColumnField("name", ColumnKind.Utf8),
      )
      write(columns, path, 2)
      val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))
      ParquetPages.reset()
      cellsOf(
        Sql.run("select min(id), max(id), count(*) from t", tables),
      ) shouldBe Vector(Vector(Cell.Null, Cell.Null, Cell.Int64(3L)))
      cellsOf(
        Sql.run("select min(name), max(name), count(name) from t", tables),
      ) shouldBe Vector(Vector(Cell.Null, Cell.Null, Cell.Int64(0L)))
      ParquetPages.count shouldBe 0
    }
  }

  it should "decline filters, groups, having, input limits, and non-exact stats" in {
    withFile { path =>
      val columns = sample()
      write(columns, path, 2)
      val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(path, sampleSchema)))
      val memory = Map("t" -> Dataset.fromColumns(columns))
      List(
        "select min(id), max(id) from t where id > 0",
        "select min(id), max(id), count(*) from t where id > 0",
      ).foreach { sql =>
        ParquetPages.reset()
        val actual = cellsOf(Sql.run(sql, tables))
        ParquetPages.count should be > 0
        actual shouldBe cellsOf(Sql.run(sql, memory))
      }
      List(
        "select name, min(id), max(id) from t group by name order by name",
        "select name, min(id), max(id) from t group by name having count(*) > 0 order by name",
      ).foreach { sql =>
        ParquetPages.reset()
        cellsOf(Sql.run(sql, tables)) shouldBe cellsOf(Sql.run(sql, memory))
        ParquetPages.count should be > 0
      }
      val high = QueryOptions(maxInputRows = Some(100L))
      ParquetPages.reset()
      val limitedSql = "select min(id), max(id) from t"
      cellsOf(Sql.run(limitedSql, tables, Seq.empty, high)) shouldBe cellsOf(
        Sql.run(limitedSql, memory, Seq.empty, high),
      )
      ParquetPages.count should be > 0
      val low = QueryOptions(maxInputRows = Some(2L))
      intercept[RowLimitExceededException] {
        val _ = cellsOf(Sql.run(limitedSql, tables, Seq.empty, low))
      }
    }
    withFile { path =>
      writeParquet(path, Vector(Vector(dictValues(Vector(Some("b"), Some("a"), None)))))
      val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(path, textSchema)))
      val memory = Map(
        "t" -> Dataset.fromColumns(
          Vector(Column.nullableUtf8("s", Array("b", "a", ""), Array(true, true, false))),
        ),
      )
      ParquetPages.reset()
      cellsOf(Sql.run("select min(s), max(s) from t", tables)) shouldBe
        cellsOf(Sql.run("select min(s), max(s) from t", memory))
      ParquetPages.count should be > 0
    }
    withFile { path =>
      val raw = "a".getBytes(StandardCharsets.UTF_8)
      val inexact = stats(Some(0L), Some(raw), Some(raw), minExact = false, maxExact = false)
      writeParquet(
        path,
        Vector(Vector(dictValues(Vector(Some("a"), Some("b"))))),
        Some(inexact),
      )
      val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(path, textSchema)))
      ParquetPages.reset()
      cellsOf(Sql.run("select min(s), max(s) from t", tables)) shouldBe
        Vector(Vector(Cell.Utf8("a"), Cell.Utf8("b")))
      ParquetPages.count should be > 0
    }
  }

  private def sample(): Vector[Column] =
    val ids = Array(-5, 10, 0, 0, -1, 3)
    val names = Array("cafe", "café", "", "", "b", "")
    val days = Array(-1, 0, 0, 0, 5, 2)
    val moments = Array(-1000L, 0L, 0L, 0L, 50L, 7L)
    val amounts = Array(-150L, 20L, 0L, 0L, 250L, 0L)
    val flags = Array(true, false, false, false, true, false)
    val scores = Array(1.0, Double.NaN, 0.0, 0.0, -0.0, 2.5)
    val emptyBin = BinaryBytes(Array.emptyByteArray)
    val bins = Array(
      BinaryBytes(Array[Byte](1, 2)),
      emptyBin,
      emptyBin,
      emptyBin,
      emptyBin,
      emptyBin,
    )
    val binPresent = Array(true, false, false, false, false, false)
    val msbs = Array(1L, 0L, 0L, 0L, 0L, 0L)
    val lsbs = Array(2L, 0L, 0L, 0L, 0L, 0L)
    val one = Array(true, false, false, false, false, false)
    Vector(
      Column.nullableInt32("id", ids, gaps),
      Column.nullableUtf8("name", names, gaps),
      Column.nullableDate("day", days, gaps),
      Column.nullableTimestamp("moment", moments, gaps),
      Column.nullableDecimal("amount", 4, 2, amounts, gaps),
      Column.nullableBool("flag", flags, gaps),
      Column.nullableFloat64("score", scores, gaps),
      Column.nullableBinary("bin", bins, binPresent),
      Column.nullableUuid("uid", msbs, lsbs, one),
    )

  private val sampleSchema: Vector[ColumnField] = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("day", ColumnKind.Date),
    ColumnField("moment", ColumnKind.Timestamp),
    ColumnField("amount", ColumnKind.Decimal(4, 2)),
    ColumnField("flag", ColumnKind.Bool),
    ColumnField("score", ColumnKind.Float64),
    ColumnField("bin", ColumnKind.Binary),
    ColumnField("uid", ColumnKind.Uuid),
  )

  private def write(columns: Vector[Column], path: Path, rowGroupRows: Int): Unit =
    ParquetWriter.write(Dataset.fromColumns(columns), path, rowGroupRows)

  private def grouped(
      source: TableSource,
      keys: Vector[Int],
      measures: Vector[Measure],
  ): (Vector[Vector[Cell]], Int) =
    ParquetPages.reset()
    val rows = Dataset
      .fromSource(source)
      .groupColumns(keys, measures)
      .collect()
      .map(_.cells)
      .toVector
    (rows, ParquetPages.count)

  private def memoryGrouped(
      columns: Vector[Column],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Vector[Vector[Cell]] =
    Dataset.fromColumns(columns).groupColumns(keys, measures).collect().map(_.cells).toVector

  private def scalar(result: QueryResult): Long = result match
    case QueryResult.Value(Some(value), _) => value
    case QueryResult.Value(None, _) => fail("expected a scalar")
    case QueryResult.Rows(_) => fail("expected a scalar")

  private def cellsOf(result: QueryResult): Vector[Vector[Cell]] = result match
    case QueryResult.Rows(rows) => rows.collect().map(_.cells).toVector
    case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")

    case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def fieldsOf(result: QueryResult): Option[Vector[ColumnField]] = result match
    case QueryResult.Value(None, _) => fail("expected a scalar value")
    case QueryResult.Rows(rows) => WideFields.known(rows.plan)
    case QueryResult.Value(Some(_), rows) => WideFields.known(rows.plan)

  private def withFile(body: Path => Unit): Unit =
    val path = Files.createTempFile("scarlet-meta-agg", ".parquet")
    try body(path)
    finally
      val _ = Files.deleteIfExists(path)

  private def withFiles(count: Int)(body: Vector[Path] => Unit): Unit =
    val paths = Vector.fill(count)(Files.createTempFile("scarlet-meta-agg", ".parquet"))
    try body(paths)
    finally
      paths.foreach { path =>
        val _ = Files.deleteIfExists(path)
      }

  private def writeEmpty(path: Path): Unit =
    val metaOut = ByteArrayOutputStream()
    val meta = ThriftStruct(metaOut)
    meta.intField(1, 1L)
    meta.listHeader(2, 2, Thrift.StructType)
    meta.listStruct { root =>
      root.textField(4, "schema")
      root.intField(5, 1L)
    }
    meta.listStruct { leaf =>
      leaf.intField(1, ParquetFormat.TypeInt32.toLong)
      leaf.intField(3, ParquetFormat.RepetitionOptional.toLong)
      leaf.textField(4, "id")
    }
    meta.longField(3, 0L)
    meta.stop()
    val footer = meta.bytes
    val out = ByteArrayOutputStream()
    out.write("PAR1".getBytes(StandardCharsets.US_ASCII))
    out.write(footer)
    out.write(littleEndianInt(footer.length))
    out.write("PAR1".getBytes(StandardCharsets.US_ASCII))
    val _ = Files.write(path, out.toByteArray)

  private def intLeaf(name: String): LeafSchema =
    LeafSchema(name, ParquetFormat.TypeInt32, true, None, None, None, None, None, None)

  private def utf8Leaf(name: String): LeafSchema =
    LeafSchema(
      name,
      ParquetFormat.TypeByteArray,
      true,
      None,
      Some(ParquetFormat.ConvertedUtf8),
      None,
      None,
      None,
      None,
    )

  private def stats(
      nullCount: Option[Long],
      minBytes: Option[Array[Byte]],
      maxBytes: Option[Array[Byte]],
      minExact: Boolean = true,
      maxExact: Boolean = true,
      minIsValue: Boolean = true,
      maxIsValue: Boolean = true,
  ): ParquetMeta.ChunkStatistics =
    ParquetMeta.ChunkStatistics(
      nullCount,
      minBytes,
      maxBytes,
      minIsValue,
      maxIsValue,
      minExact,
      maxExact,
    )

  private def group(
      rows: Long,
      statistics: ParquetMeta.ChunkStatistics,
  ): ParquetMeta.RowGroupMeta =
    val physical =
      if statistics.minBytes.exists(_.length == 4) || statistics.maxBytes.exists(_.length == 4)
      then ParquetFormat.TypeInt32
      else ParquetFormat.TypeByteArray
    ParquetMeta.RowGroupMeta(
      rows,
      Vector(
        ParquetMeta.ColumnChunkMeta(
          physical,
          ParquetFormat.Uncompressed,
          rows,
          1L,
          1L,
          0L,
          None,
          Some(statistics),
        ),
      ),
    )

  private def extremum(
      leaf: LeafSchema,
      field: ColumnField,
      groups: Vector[ParquetMeta.RowGroupMeta],
      orders: Vector[Boolean],
      least: Boolean,
  ): Option[Cell] =
    val rows = groups.foldLeft(0L)((total, group) => total + group.numRows)
    ParquetAggregates.extremum(
      ParquetMeta.FileMeta(rows, Vector(leaf), groups, orders),
      Vector(field),
      0,
      least,
    )

  private def leInt(value: Int): Array[Byte] =
    Array(
      (value & 0xff).toByte,
      ((value >>> 8) & 0xff).toByte,
      ((value >>> 16) & 0xff).toByte,
      ((value >>> 24) & 0xff).toByte,
    )

  private def corruptPayload(path: Path, groupIndex: Int): Unit =
    val file = new RandomAccessFile(path.toFile, "rw")
    try
      val meta = ParquetMeta.readFooter(file)
      val group = meta.rowGroups.lift(groupIndex).getOrElse(fail(s"missing group $groupIndex"))
      val chunk = group.chunks.lift(0).getOrElse(fail("missing chunk"))
      file.seek(chunk.dataPageOffset)
      val window = new Array[Byte](128)
      val read = file.read(window)
      if read <= 0 then fail("the data page header is missing")
      val header = ParquetMeta.parsePageHeader(ThriftReader(window.take(read)))
      file.seek(chunk.dataPageOffset + header.headerBytes.toLong)
      file.write(0xff)
    finally file.close()

  private def dictValues(values: Vector[Option[String]]): RawChunk =
    val entries = values.flatMap(_.toVector).distinct
    val indexOf = entries.zipWithIndex.toMap
    val indices = values.map {
      case Some(text) =>
        indexOf.getOrElse(text, fail(s"missing dictionary entry $text"))
      case None => -1
    }.toArray
    dictUtf8Chunk("s", entries, indices)

  private final case class RawChunk(
      name: String,
      dictionaryPage: Option[Array[Byte]],
      dataPages: Vector[Array[Byte]],
      numValues: Int,
  )

  private def dictUtf8Chunk(
      name: String,
      dictionary: Vector[String],
      indices: Array[Int],
  ): RawChunk =
    RawChunk(
      name,
      Some(utf8DictPage(dictionary)),
      Vector(utf8DictDataPage(indices, dictionary.length)),
      indices.length,
    )

  private def writeParquet(
      path: Path,
      groups: Vector[Vector[RawChunk]],
      statistics: Option[ParquetMeta.ChunkStatistics] = None,
  ): Unit =
    val out = ByteArrayOutputStream()
    out.write("PAR1".getBytes(StandardCharsets.US_ASCII))
    val written = groups.map { chunks =>
      chunks.map { chunk =>
        val start = out.size().toLong
        val dictBytes = chunk.dictionaryPage.getOrElse(Array.empty[Byte])
        val dataBytes = chunk.dataPages.foldLeft(Array.empty[Byte])((acc, page) => acc ++ page)
        out.write(dictBytes)
        out.write(dataBytes)
        WrittenChunk(
          chunk,
          if chunk.dictionaryPage.isDefined then Some(start) else None,
          start + dictBytes.length.toLong,
          dictBytes.length + dataBytes.length,
        )
      }
    }
    val footer = footerOf(written, statistics)
    out.write(footer)
    out.write(littleEndianInt(footer.length))
    out.write("PAR1".getBytes(StandardCharsets.US_ASCII))
    val _ = Files.write(path, out.toByteArray)

  private final case class WrittenChunk(
      chunk: RawChunk,
      dictionaryOffset: Option[Long],
      dataOffset: Long,
      totalSize: Int,
  )

  private def footerOf(
      groups: Vector[Vector[WrittenChunk]],
      statistics: Option[ParquetMeta.ChunkStatistics],
  ): Array[Byte] =
    val first = groups.lift(0).getOrElse(throw new IllegalArgumentException("no row group"))
    val metaOut = ByteArrayOutputStream()
    val meta = ThriftStruct(metaOut)
    meta.intField(1, 1L)
    meta.listHeader(2, first.length + 1, Thrift.StructType)
    meta.listStruct { root =>
      root.textField(4, "schema")
      root.intField(5, first.length.toLong)
    }
    first.foreach { written =>
      meta.listStruct { element =>
        element.intField(1, ParquetFormat.TypeByteArray.toLong)
        element.intField(3, ParquetFormat.RepetitionOptional.toLong)
        element.textField(4, written.chunk.name)
        element.intField(6, ParquetFormat.ConvertedUtf8.toLong)
        element.unionField(10, ParquetFormat.LogicalString)(_ => ())
      }
    }
    meta.longField(3, groups.flatten.map(_.chunk.numValues.toLong).sum)
    meta.listHeader(4, groups.length, Thrift.StructType)
    groups.foreach { group =>
      meta.listStruct { rowGroup =>
        rowGroup.listHeader(1, group.length, Thrift.StructType)
        group.foreach { written =>
          rowGroup.listStruct { columnChunk =>
            columnChunk.longField(2, written.dataOffset)
            columnChunk.structField(3) { metaData =>
              metaData.intField(1, ParquetFormat.TypeByteArray.toLong)
              val encodings =
                if written.dictionaryOffset.isDefined then
                  Vector(ParquetFormat.Plain, ParquetFormat.Rle, ParquetFormat.RleDictionary)
                else Vector(ParquetFormat.Plain, ParquetFormat.Rle)
              metaData.listHeader(2, encodings.length, Thrift.I32)
              encodings.foreach(code => metaData.intElement(code.toLong))
              metaData.listHeader(3, 1, Thrift.Binary)
              metaData.stringElement(written.chunk.name)
              metaData.intField(4, ParquetFormat.Uncompressed.toLong)
              metaData.longField(5, written.chunk.numValues.toLong)
              metaData.longField(6, written.totalSize.toLong)
              metaData.longField(7, written.totalSize.toLong)
              metaData.longField(9, written.dataOffset)
              written.dictionaryOffset.foreach(offset => metaData.longField(11, offset))
              statistics.foreach { stats =>
                metaData.structField(12) { found =>
                  stats.nullCount.foreach(count => found.longField(3, count))
                  stats.maxBytes.foreach(bytes => found.binaryField(5, bytes))
                  stats.minBytes.foreach(bytes => found.binaryField(6, bytes))
                  found.boolField(7, stats.maxExact)
                  found.boolField(8, stats.minExact)
                }
              }
            }
          }
        }
        rowGroup.longField(2, group.map(_.totalSize.toLong).sum)
        rowGroup.longField(3, group.map(_.chunk.numValues.toLong).sum)
      }
    }
    meta.stop()
    meta.bytes

  private def utf8DictPage(entries: Vector[String]): Array[Byte] =
    val bodyOut = ByteArrayOutputStream()
    entries.foreach { entry =>
      val bytes = entry.getBytes(StandardCharsets.UTF_8)
      bodyOut.write(littleEndianInt(bytes.length))
      bodyOut.write(bytes)
    }
    val body = bodyOut.toByteArray
    pageHeader(ParquetFormat.DictionaryPage, body.length, entries.length, ParquetFormat.Plain) ++
      body

  private def utf8DictDataPage(indices: Array[Int], dictSize: Int): Array[Byte] =
    val present = indices.map(code => if code >= 0 then 1 else 0)
    val levels = Rle.encode(present, 1)
    val nonNull = indices.filter(_ >= 0)
    val width = Rle.widthFor(dictSize)
    val encoded = Rle.encode(nonNull, width)
    val bodyOut = ByteArrayOutputStream()
    bodyOut.write(littleEndianInt(levels.length))
    bodyOut.write(levels)
    bodyOut.write(width)
    bodyOut.write(encoded)
    val body = bodyOut.toByteArray
    pageHeader(ParquetFormat.DataPage, body.length, indices.length, ParquetFormat.RleDictionary) ++
      body

  private def utf8PlainDataPage(values: Array[Option[String]]): Array[Byte] =
    val present = values.map(value => if value.isDefined then 1 else 0)
    val levels = Rle.encode(present, 1)
    val bodyOut = ByteArrayOutputStream()
    bodyOut.write(littleEndianInt(levels.length))
    bodyOut.write(levels)
    values.foreach {
      case Some(text) =>
        val bytes = text.getBytes(StandardCharsets.UTF_8)
        bodyOut.write(littleEndianInt(bytes.length))
        bodyOut.write(bytes)
      case None => ()
    }
    val body = bodyOut.toByteArray
    pageHeader(ParquetFormat.DataPage, body.length, values.length, ParquetFormat.Plain) ++ body

  private def pageHeader(
      pageType: Int,
      bodySize: Int,
      numValues: Int,
      encoding: Int,
  ): Array[Byte] =
    val out = ByteArrayOutputStream()
    val header = ThriftStruct(out)
    header.intField(1, pageType.toLong)
    header.intField(2, bodySize.toLong)
    header.intField(3, bodySize.toLong)
    if pageType == ParquetFormat.DictionaryPage then
      header.structField(7) { dictionary =>
        dictionary.intField(1, numValues.toLong)
      }
    else
      header.structField(5) { data =>
        data.intField(1, numValues.toLong)
        data.intField(2, encoding.toLong)
        data.intField(3, ParquetFormat.Rle.toLong)
        data.intField(4, ParquetFormat.Rle.toLong)
      }
    header.stop()
    header.bytes

  private def littleEndianInt(value: Int): Array[Byte] =
    Array(
      (value & 0xff).toByte,
      ((value >>> 8) & 0xff).toByte,
      ((value >>> 16) & 0xff).toByte,
      ((value >>> 24) & 0xff).toByte,
    )
