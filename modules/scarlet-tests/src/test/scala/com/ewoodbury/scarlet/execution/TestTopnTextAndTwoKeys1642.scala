package com.ewoodbury.scarlet.execution

import java.nio.file.Files

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}

/**
 * Top rows by a text key, and by two keys, against DuckDB. Null keys, an empty table, several
 * threads, and spilling on and off. A stopped query leaves no file and no reservation.
 */
class TestTopnTextAndTwoKeys1642 extends AnyFlatSpec with SpillCheck with SqlQueryCheck:

  private val rows = 10000

  private val tables: Map[String, Dataset[Row]] = Map("t" -> table(rows))

  private val empty: Map[String, Dataset[Row]] = Map("t" -> table(0))

  private def table(count: Int): Dataset[Row] =
    val comment = Array.tabulate(count) { i =>
      if i % 40 == 0 then "aaa-key-" + (i % 7).toString + "-" + i.toString
      else "zzz-" + (i % 500).toString + "-" + i.toString
    }
    SqlFixtures.columns(
      WideInput.nullableStrings("c", comment, Array.tabulate(count)(i => i % 29 != 0)),
      WideInput.nullableInts(
        "price",
        Array.tabulate(count)(i => 100000 - (i % 97)),
        Array.tabulate(count)(i => i % 17 != 0),
      ),
      WideInput.nullableDates(
        "ship",
        Array.tabulate(count)(i => 18000 + (i % 400)),
        Array.tabulate(count)(i => i % 13 != 0),
      ),
      WideInput.ints("id", Array.tabulate(count)(identity)),
    )

  private def agree(sql: String, input: Map[String, Dataset[Row]], dates: Set[String]): Unit =
    withClue(s"$sql: ") {
      val (wanted, _) = duckPaths(sql, input, dates = dates)
      inMemory(sql, input) shouldBe wanted.toVector
      Vector(1, 4).foreach { threads =>
        val (tiny, _) = spilled(sql, input, Tiny, threads)
        tiny shouldBe wanted.toVector
        val (usual, _) = spilled(sql, input, Usual, threads, optimize = false)
        usual shouldBe wanted.toVector
      }
    }

  "top rows" should "match DuckDB for text keys, two keys, nulls, and an empty table" in {
    agree("select c, id from t order by c nulls last, id limit 100", tables, Set.empty)
    agree("select c, price, id from t order by c, price, id limit 50", tables, Set.empty)
    agree(
      "select id, ship, price from t " +
        "order by ship desc nulls last, price nulls last, id limit 100",
      tables,
      Set.empty,
    )
    agree("select c, id from t order by c desc nulls first, id limit 30", tables, Set.empty)
    agree("select c, id from t order by c, id limit 0", tables, Set.empty)
    agree("select c, id from t order by c, id limit 10", empty, Set.empty)
  }

  it should "match DuckDB for a parquet top-n, including tied leads and spill on or off" in {
    val count = 4000
    def pad(n: Int, width: Int): String =
      val raw = n.toString
      val zeros = width - raw.length
      if zeros <= 0 then raw else "0" * zeros + raw
    val comment = Array.tabulate(count) { i =>
      if i >= 3600 then "aaaaaaa" + pad(3999 - i, 4) + "x" + i.toString
      else "zzz-" + pad(i, 5) + "-tail"
    }
    val present = Array.tabulate(count)(i => i % 2000 != 0)
    val table = SqlFixtures.columns(
      WideInput.nullableStrings("c", comment, present),
      WideInput.ints("id", Array.tabulate(count)(i => if i >= 3800 then i - 3800 else 100000 + i)),
      WideInput.strings("note", Array.tabulate(count)(i => "note-" + i.toString)),
      WideInput.dates(
        "day",
        Array.tabulate(count)(i => if i >= 3900 then 20000 + (i - 3900) else 1000 + (i % 50)),
      ),
      WideInput.ints(
        "k",
        Array.tabulate(count)(i => if i >= 3700 then 3700 - i else 5000 + (i % 30)),
      ),
    )
    val dir = Files.createTempDirectory("topn-1642")
    val path = dir.resolve("rows.parquet")
    try
      ParquetWriter.write(table, path, rowGroupRows = 500)
      val input = Map("t" -> Dataset.fromSource(ParquetReader.source(path)))
      // Later rows share the winning lead and sort first. Dropping that tie would miss them.
      agreeParquet(
        "select c, id, note from t order by c nulls last, id limit 50",
        input,
        Vector(Cell.Utf8("aaaaaaa0000x3999"), Cell.Int32(199), Cell.Utf8("note-3999")),
      )
      agreeParquet(
        "select c, id from t order by c desc nulls first, id limit 10",
        input,
        Vector(Cell.Null, Cell.Int32(100000)),
      )
      agreeParquet(
        "select day, id, note from t order by day desc nulls last, id limit 20",
        input,
        Vector(Cell.Date(20099), Cell.Int32(199), Cell.Utf8("note-3999")),
      )
      agreeParquet(
        "select k, id from t order by k, id limit 15",
        input,
        Vector(Cell.Int32(3700 - 3999), Cell.Int32(199)),
      )
    finally
      val _ = Files.deleteIfExists(path)
      val _ = Files.deleteIfExists(dir)
  }

  it should "match DuckDB when a filter sits in front of a parquet top-n" in {
    val count = 200
    val cut = 50
    def pad(n: Int, width: Int): String =
      val raw = n.toString
      val zeros = width - raw.length
      if zeros <= 0 then raw else "0" * zeros + raw
    // The first row group holds the best lead and fails every filter. The winner is row `cut`.
    val table = SqlFixtures.columns(
      WideInput.strings("c", Array.tabulate(count)(i => "ccccccc-" + pad(i, 3))),
      WideInput.ints("id", Array.tabulate(count)(i => if i < cut then i else 100 + i)),
      WideInput.strings(
        "note",
        Array.tabulate(count) { i =>
          if i < cut then "a" + pad(i, 2)
          else if i == cut then "also"
          else "zzzz" + pad(i, 4)
        },
      ),
      WideInput.dates(
        "day",
        Array.tabulate(count) { i =>
          if i < cut then 30000 - i
          else if i == cut then 20000
          else 1000 + i
        },
      ),
      WideInput.ints(
        "k",
        Array.tabulate(count) { i =>
          if i < cut then -1000 - i
          else if i == cut then 0
          else 1000 + i
        },
      ),
    )
    val dir = Files.createTempDirectory("topn-1642-filter")
    val path = dir.resolve("rows.parquet")
    try
      ParquetWriter.write(table, path, rowGroupRows = cut)
      val input = Map("t" -> Dataset.fromSource(ParquetReader.source(path)))
      agreeParquet(
        "select note from t where char_length(note) > 3 order by note limit 1",
        input,
        Vector(Cell.Utf8("also")),
      )
      agreeParquet(
        "select day, note from t where char_length(note) > 3 order by day desc limit 1",
        input,
        Vector(Cell.Date(20000), Cell.Utf8("also")),
      )
      agreeParquet(
        "select c, id from t where id > 50 order by c limit 1",
        input,
        Vector(Cell.Utf8("ccccccc-050"), Cell.Int32(150)),
      )
      agreeParquet(
        "select c from t where c >= 'ccccccc-050' order by c limit 1",
        input,
        Vector(Cell.Utf8("ccccccc-050")),
      )
      agreeParquet(
        "select day, id from t where day < date '2038-06-13' order by day desc limit 1",
        input,
        Vector(Cell.Date(20000), Cell.Int32(150)),
      )
      agreeParquet(
        "select day, id from t where id > 50 order by day desc limit 1",
        input,
        Vector(Cell.Date(20000), Cell.Int32(150)),
      )
      agreeParquet(
        "select k, id from t where id > 50 order by k limit 1",
        input,
        Vector(Cell.Int32(0), Cell.Int32(150)),
      )
      agreeParquet(
        "select k, id from t where k >= 0 order by k limit 1",
        input,
        Vector(Cell.Int32(0), Cell.Int32(150)),
      )
    finally
      val _ = Files.deleteIfExists(path)
      val _ = Files.deleteIfExists(dir)
  }

  /** Parquet top-n against DuckDB, with spilling off and on at one and four threads. */
  private def agreeParquet(
      sql: String,
      input: Map[String, Dataset[Row]],
      head: Vector[Cell],
  ): Unit =
    withClue(s"$sql: ") {
      val (wanted, _) = duckPaths(sql, input, dates = Set.empty)
      wanted.headOption shouldBe Some(head)
      inMemory(sql, input) shouldBe wanted.toVector
      Vector(1, 4).foreach { threads =>
        val (tiny, _) = spilled(sql, input, Tiny, threads)
        tiny shouldBe wanted.toVector
      }
    }

  it should "leave no file when a sort is cancelled or the disk is full" in {
    val sql = "select c, price, id from t order by c, price, id"
    val wanted = inMemory(sql, tables)
    val (got, files) = spilled(sql, tables, Tiny)
    files should be > 0L
    got shouldBe wanted
    leavesNothing(sql, tables)
  }
