package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.note.DictPageNote
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Dictionary-encoded Parquet strings stay on the shared dictionary instances through a real scan,
 * so `groupBy`, `distinct`, and `count(distinct)` match an in-memory table while `DictCode`
 * interns each dictionary entry once. A wide UTF-8 join key does not lower, so the string-key join
 * is the typed pair join over those scanned values. Plain and mixed chunks keep the per-row
 * intern. Nulls, empty strings, and non-ASCII text stay on both paths.
 */
class TestParquetDictPassthrough extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    DictPageNote.resetProof()
    DictPageNote.passThrough = true

  override def afterEach(): Unit =
    DictPageNote.passThrough = false
    super.afterEach()

  private val rowCount = 80
  private val groupRows = 20

  "a dictionary parquet scan" should "match memory for group, distinct, and count distinct" in {
    withDir { dir =>
      val (values, present, ids) = dictionaryRows
      val left = Vector(
        WideInput.nullableStrings("name", values, present),
        WideInput.ints("id", ids),
      )
      val schema = Vector(
        ColumnField("name", ColumnKind.Utf8),
        ColumnField("id", ColumnKind.Int32),
      )
      val leftPath = dir.resolve("left.parquet")
      ParquetWriter.write(Dataset.ofColumns(left), leftPath, rowGroupRows = groupRows)
      val parquet = Map("t" -> ParquetReader.source(leftPath, schema))
      val memory = Map("t" -> Dataset.ofColumns(left))
      val grouped = "select name, count(*) as c from t group by name order by name"
      val distinct = "select distinct name from t order by name"
      val counted = "select count(distinct name) from t"
      sameRows(grouped, parquet, memory)
      sameRows(distinct, parquet, memory)
      sameScalar(counted, parquet, memory)
    }
  }

  it should "match memory for a typed string-key join" in {
    withDir { dir =>
      val (values, present, ids) = dictionaryRows
      val left = Vector(
        WideInput.nullableStrings("name", values, present),
        WideInput.ints("id", ids),
      )
      val schema = Vector(
        ColumnField("name", ColumnKind.Utf8),
        ColumnField("id", ColumnKind.Int32),
      )
      val leftPath = dir.resolve("left.parquet")
      // One row group keeps a single dictionary. SQL and wide `joinColumns` both refuse a UTF-8
      // key, so the string-key join is the typed pair join over the scanned cells.
      ParquetWriter.write(Dataset.ofColumns(left), leftPath, rowGroupRows = rowCount)
      val rightNames = Array("ada", "ada", "", "caf\u00e9", "bob", "\uD83D\uDE00")
      val rightTags = Array("one", "two", "blank", "accent", "robert", "smile")
      val right = Vector(
        WideInput.strings("name", rightNames),
        WideInput.strings("tag", rightTags),
      )
      val rightSchema = Vector(
        ColumnField("name", ColumnKind.Utf8),
        ColumnField("tag", ColumnKind.Utf8),
      )
      val rightPath = dir.resolve("right.parquet")
      ParquetWriter.write(Dataset.ofColumns(right), rightPath, rowGroupRows = rightNames.length)
      val found = Dataset
        .from(nameIds(ParquetReader.read(leftPath, schema)))
        .join(Dataset.from(nameTags(ParquetReader.read(rightPath, rightSchema))))
        .collect()
        .toVector
      val expected = Dataset
        .from(nameIds(Dataset.ofColumns(left)))
        .join(Dataset.from(nameTags(Dataset.ofColumns(right))))
        .collect()
        .toVector
      found should contain theSameElementsAs expected
      found.exists { case (name, _) => name.isEmpty } shouldBe true
      found.exists { case (name, _) => name == "caf\u00e9" } shouldBe true
    }
  }

  it should "intern each dictionary entry once across row groups" in {
    withDir { dir =>
      val (values, present, ids) = dictionaryRows
      val columns = Vector(
        WideInput.nullableStrings("name", values, present),
        WideInput.ints("id", ids),
      )
      val schema = Vector(
        ColumnField("name", ColumnKind.Utf8),
        ColumnField("id", ColumnKind.Int32),
      )
      val path = dir.resolve("left.parquet")
      ParquetWriter.write(Dataset.ofColumns(columns), path, rowGroupRows = groupRows)
      val sql = "select name, count(*) as c from t group by name order by name"
      val tables = Map("t" -> ParquetReader.source(path, schema))
      DictPageNote.resetProof()
      val found = cellsOf(Sql.run(sql, tables))
      val entries = DictPageNote.entryInterns
      val internedRows = DictPageNote.rowInterns
      found shouldBe cellsOf(Sql.run(sql, Map("t" -> Dataset.ofColumns(columns))))
      internedRows shouldBe 0L
      entries should be > 0L
      entries should be < rowCount.toLong
    }
  }

  it should "keep the fast path when later row groups are skipped" in {
    withDir { dir =>
      val (values, present, ids) = dictionaryRows
      val columns = Vector(
        WideInput.nullableStrings("name", values, present),
        WideInput.ints("id", ids),
      )
      val schema = Vector(
        ColumnField("name", ColumnKind.Utf8),
        ColumnField("id", ColumnKind.Int32),
      )
      val path = dir.resolve("left.parquet")
      ParquetWriter.write(Dataset.ofColumns(columns), path, rowGroupRows = groupRows)
      val tables = Map("t" -> ParquetReader.source(path, schema))
      val memory = Map("t" -> Dataset.ofColumns(columns))
      ParquetPages.reset()
      val _ = cellsOf(Sql.run("select name, id from t", tables))
      val fullPages = ParquetPages.count
      ParquetPages.reset()
      val filteredSql = "select name from t where id < 5 order by name"
      cellsOf(Sql.run(filteredSql, tables)) shouldBe cellsOf(Sql.run(filteredSql, memory))
      ParquetPages.count should be < fullPages
      val grouped = "select name, count(*) as c from t where id < 5 group by name order by name"
      DictPageNote.resetProof()
      val found = cellsOf(Sql.run(grouped, tables))
      val entries = DictPageNote.entryInterns
      val internedRows = DictPageNote.rowInterns
      found shouldBe cellsOf(Sql.run(grouped, memory))
      internedRows shouldBe 0L
      entries should be > 0L
      entries should be < rowCount.toLong
    }
  }

  "a plain string column" should "keep per-row interning and match memory" in {
    withDir { dir =>
      val n = 300
      val values = Array.tabulate(n)(i => s"distinct-$i-value")
      val columns = Vector(WideInput.strings("name", values))
      val schema = Vector(ColumnField("name", ColumnKind.Utf8))
      val path = dir.resolve("plain.parquet")
      ParquetWriter.write(Dataset.ofColumns(columns), path)
      val sql = "select name, count(*) as c from t group by name order by name"
      val tables = Map("t" -> ParquetReader.source(path, schema))
      DictPageNote.resetProof()
      val found = cellsOf(Sql.run(sql, tables))
      val internedRows = DictPageNote.rowInterns
      found shouldBe cellsOf(Sql.run(sql, Map("t" -> Dataset.ofColumns(columns))))
      internedRows should be > 0L
    }
  }

  "mixed dictionary and plain chunks" should "match memory, including a page-skipping filter" in {
    withDir { dir =>
      val n = 20031
      val names = Array("ada", "", "caf\u00e9", "\uD83D\uDE00")
      val values = Array.tabulate(n)(i => names(i % names.length))
      val present = Array.tabulate(n)(i => i % 17 != 0)
      val ids = Array.tabulate(n)(identity)
      val columns = Vector(
        WideInput.nullableStrings("name", values, present),
        WideInput.ints("id", ids),
      )
      val schema = Vector(
        ColumnField("name", ColumnKind.Utf8),
        ColumnField("id", ColumnKind.Int32),
      )
      val path = dir.resolve("mixed.parquet")
      // The first group is past the plain-page split, so it stays PLAIN. The short tail is a
      // dictionary chunk. `id < 10` skips the later plain page and the dictionary group.
      ParquetWriter.write(Dataset.ofColumns(columns), path, rowGroupRows = 20001)
      val tables = Map("t" -> ParquetReader.source(path, schema))
      val memory = Map("t" -> Dataset.ofColumns(columns))
      val grouped = "select name, count(*) as c from t group by name order by name"
      DictPageNote.resetProof()
      val found = cellsOf(Sql.run(grouped, tables))
      val internedRows = DictPageNote.rowInterns
      found shouldBe cellsOf(Sql.run(grouped, memory))
      internedRows should be > 0L
      val filtered =
        "select name, count(*) as c from t where id < 10 group by name order by name"
      cellsOf(Sql.run(filtered, tables)) shouldBe cellsOf(Sql.run(filtered, memory))
    }
  }

  "a dictionary group by" should "intern fewer strings than the per-row path" in {
    withDir { dir =>
      val n = 16000
      val names = Array("ada", "", "caf\u00e9", "\uD83D\uDE00", "bob", "north", "south", "gold")
      val values = Array.tabulate(n)(i => names(i % names.length))
      val present = Array.tabulate(n)(i => i % 17 != 0)
      val columns = Vector(WideInput.nullableStrings("name", values, present))
      val schema = Vector(ColumnField("name", ColumnKind.Utf8))
      val path = dir.resolve("time.parquet")
      ParquetWriter.write(Dataset.ofColumns(columns), path, rowGroupRows = 8000)
      val sql = "select name, count(*) as c from t group by name order by name"
      val tables = Map("t" -> ParquetReader.source(path, schema))
      val memory = Map("t" -> Dataset.ofColumns(columns))
      val expected = cellsOf(Sql.run(sql, memory))
      val timed = timeBoth(sql, tables, expected, rounds = 5)
      timed.slowRows should be > 0L
      timed.fastRows shouldBe 0L
      timed.fastEntries should be > 0L
      timed.fastEntries should be < n.toLong
      info(
        s"dict groupBy rows=$n medianSlowNs=${timed.slowNs} medianFastNs=${timed.fastNs} " +
          s"slowInterns=${timed.slowRows} fastEntries=${timed.fastEntries}",
      )
    }
  }

  "a larger dictionary" should "match memory for group, distinct, and count distinct" in {
    withDir { dir =>
      val n = 100000
      val phrases = Array.tabulate(4096) { i =>
        s"search phrase $i clickbench token url.example/$i"
      }
      val values = Array.tabulate(n)(i => phrases(i % phrases.length))
      val present = Array.tabulate(n)(i => i % 17 != 0)
      val columns = Vector(WideInput.nullableStrings("name", values, present))
      val schema = Vector(ColumnField("name", ColumnKind.Utf8))
      val path = dir.resolve("wide.parquet")
      ParquetWriter.write(Dataset.ofColumns(columns), path, rowGroupRows = 20000)
      val tables = Map("t" -> ParquetReader.source(path, schema))
      val memory = Map("t" -> Dataset.ofColumns(columns))
      val grouped = "select name, count(*) as c from t group by name order by name"
      val distinct = "select distinct name from t order by name"
      val counted = "select count(distinct name) from t"
      val groupTimed = timeBoth(grouped, tables, cellsOf(Sql.run(grouped, memory)), rounds = 5)
      groupTimed.fastRows shouldBe 0L
      groupTimed.fastEntries should be > 0L
      groupTimed.fastEntries should be < n.toLong
      val distinctTimed =
        timeBoth(distinct, tables, cellsOf(Sql.run(distinct, memory)), rounds = 5)
      distinctTimed.fastRows shouldBe 0L
      val countTimed = timeScalarBoth(counted, tables, memory, rounds = 5)
      countTimed.fastRows shouldBe 0L
      info(
        s"dict rows=$n phrases=${phrases.length} " +
          s"groupSlowNs=${groupTimed.slowNs} groupFastNs=${groupTimed.fastNs} " +
          s"distinctSlowNs=${distinctTimed.slowNs} distinctFastNs=${distinctTimed.fastNs} " +
          s"countSlowNs=${countTimed.slowNs} countFastNs=${countTimed.fastNs} " +
          s"groupEntries=${groupTimed.fastEntries}",
      )
    }
  }

  private case class Timed(
      slowNs: Long,
      fastNs: Long,
      slowRows: Long,
      fastRows: Long,
      fastEntries: Long,
  )

  /**
   * Median of `rounds` runs. Each round times the per-row path and the noted path, alternating
   * which one runs first, after one discarded warmup of each. The timed region is the same
   * `Sql.run` plus collect the delivery measured.
   */
  private def timeBoth(
      sql: String,
      tables: Map[String, TableSource],
      expected: Vector[Vector[Cell]],
      rounds: Int,
  ): Timed =
    val _ = timeOnce(sql, tables, noted = false)
    val _ = timeOnce(sql, tables, noted = true)
    val samples = (0 until rounds).map { round =>
      val notedFirst = round % 2 == 1
      val first = timeOnce(sql, tables, noted = notedFirst)
      val second = timeOnce(sql, tables, noted = !notedFirst)
      first._4 shouldBe expected
      second._4 shouldBe expected
      if notedFirst then (second._1, first._1, second._2, first._2, first._3)
      else (first._1, second._1, first._2, second._2, second._3)
    }
    val last = samples.lastOption.getOrElse((0L, 0L, 0L, 0L, 0L))
    Timed(median(samples.map(_._1)), median(samples.map(_._2)), last._3, last._4, last._5)

  private def timeScalarBoth(
      sql: String,
      tables: Map[String, TableSource],
      memory: Map[String, Dataset[Row]],
      rounds: Int,
  ): Timed =
    val expected = scalar(Sql.run(sql, memory))
    def once(noted: Boolean): (Long, Long, Long) =
      DictPageNote.passThrough = noted
      try
        DictPageNote.resetProof()
        val started = System.nanoTime()
        val found = scalar(Sql.run(sql, tables))
        val elapsed = System.nanoTime() - started
        found shouldBe expected
        (elapsed, DictPageNote.rowInterns, DictPageNote.entryInterns)
      finally DictPageNote.passThrough = true
    val _ = once(false)
    val _ = once(true)
    val samples = (0 until rounds).map { round =>
      val notedFirst = round % 2 == 1
      val first = once(notedFirst)
      val second = once(!notedFirst)
      if notedFirst then (second._1, first._1, second._2, first._2, first._3)
      else (first._1, second._1, first._2, second._2, second._3)
    }
    val last = samples.lastOption.getOrElse((0L, 0L, 0L, 0L, 0L))
    Timed(median(samples.map(_._1)), median(samples.map(_._2)), last._3, last._4, last._5)

  private def timeOnce(
      sql: String,
      tables: Map[String, TableSource],
      noted: Boolean,
  ): (Long, Long, Long, Vector[Vector[Cell]]) =
    DictPageNote.passThrough = noted
    try
      DictPageNote.resetProof()
      val started = System.nanoTime()
      val cells = cellsOf(Sql.run(sql, tables))
      val elapsed = System.nanoTime() - started
      val rows = DictPageNote.rowInterns
      val entries = DictPageNote.entryInterns
      (elapsed, rows, entries, cells)
    finally DictPageNote.passThrough = true

  private def median(samples: Seq[Long]): Long =
    val ordered = samples.sorted
    ordered.drop(ordered.length / 2).headOption match
      case Some(value) => value
      case None => 0L

  private def dictionaryRows: (Array[String], Array[Boolean], Array[Int]) =
    val values = Array.tabulate(rowCount) { i =>
      val group = i / groupRows
      if group == 0 then if i % 2 == 0 then "ada" else ""
      else if group == 1 then if i % 2 == 0 then "caf\u00e9" else "\uD83D\uDE00"
      else if group == 2 then if i % 2 == 0 then "bob" else "ada"
      else if i % 2 == 0 then "\uD83D\uDE00"
      else ""
    }
    val present = Array.tabulate(rowCount)(i => i % 11 != 0)
    val ids = Array.tabulate(rowCount)(identity)
    (values, present, ids)

  private def sameRows(
      sql: String,
      parquet: Map[String, TableSource],
      memory: Map[String, Dataset[Row]],
  ): Unit =
    cellsOf(Sql.run(sql, parquet)) shouldBe cellsOf(Sql.run(sql, memory))

  private def sameScalar(
      sql: String,
      parquet: Map[String, TableSource],
      memory: Map[String, Dataset[Row]],
  ): Unit =
    scalar(Sql.run(sql, parquet)) shouldBe scalar(Sql.run(sql, memory))

  private def scalar(result: QueryResult): Long = result match
    case QueryResult.Value(value, _) => value
    case QueryResult.Rows(_) => fail("expected a scalar")

  private def cellsOf(result: QueryResult): Vector[Vector[Cell]] = result match
    case QueryResult.Rows(rows) => rows.collect().map(_.cells).toVector
    case QueryResult.Value(value, _) => fail(s"expected rows, got $value")

  private def nameIds(rows: Dataset[Row]): Vector[(String, Int)] =
    rows
      .collect()
      .iterator
      .flatMap { row =>
        (row.cells.lift(0), row.cells.lift(1)) match
          case (Some(key), Some(Cell.Int32(id))) => presentText(key).map(_ -> id)
          case _ => fail("expected a name and an id")
      }
      .toVector

  private def nameTags(rows: Dataset[Row]): Vector[(String, String)] =
    rows
      .collect()
      .iterator
      .flatMap { row =>
        (row.cells.lift(0), row.cells.lift(1)) match
          case (Some(key), Some(tag)) =>
            presentText(key).flatMap(name => presentText(tag).map(name -> _))
          case _ => fail("expected a name and a tag")
      }
      .toVector

  private def presentText(cell: Cell): Option[String] = cell match
    case Cell.Utf8(text) => Some(text)
    case Cell.Null => None
    case _ => fail("expected a string cell")

  private def withDir(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-dict-pass")
    try body(dir)
    finally
      val files = Array(
        "left.parquet",
        "right.parquet",
        "plain.parquet",
        "mixed.parquet",
        "time.parquet",
        "wide.parquet",
      )
      files.foreach(name => Files.deleteIfExists(dir.resolve(name)))
      Files.deleteIfExists(dir)

end TestParquetDictPassthrough
