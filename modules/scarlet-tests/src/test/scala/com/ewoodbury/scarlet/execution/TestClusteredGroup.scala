package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import scala.util.Random

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.columnar.internal.{
  ColumnBatch,
  Int64Column,
  KeyRanges,
  LogicalType,
  Validity,
}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, ExecutionService}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Groups on a key in file order, and keys that cross a row group, a flush or many of both. */
class TestClusteredGroup extends AnyFlatSpec with Matchers with BeforeAndAfterEach with SqlBatch:

  private val schema = Vector(
    ColumnField("k", ColumnKind.Int64),
    ColumnField("d", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int64),
  )

  private val sql =
    "SELECT k, d, SUM(v), COUNT(*), COUNT(v), MIN(v), MAX(v) FROM t GROUP BY k, d ORDER BY k, d"

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private var seenCuts = (0, 0)

  /** The rows of `sql` from the columnar engine, the row engine, and the clustered runs seen. */
  private def both(
      keys: Int => Long,
      present: Int => Boolean,
      rows: Int,
      group: Int,
      query: String,
  ): (List[Vector[Cell]], List[Vector[Cell]], Int) =
    val path = Files.createTempFile("scarlet-clustered", ".parquet")
    try
      ParquetWriter.write(
        Dataset.fromColumns(
          Vector(
            Column.nullableInt64("k", Array.tabulate(rows)(keys), Array.tabulate(rows)(present)),
            Column.int32("d", Array.tabulate(rows)(i => (keys(i) % 3L).toInt)),
            Column.nullableInt64(
              "v",
              Array.tabulate(rows)(i => (i % 101).toLong - 50L),
              Array.tabulate(rows)(i => i % 13 != 0),
            ),
          ),
        ),
        path,
        rowGroupRows = group,
      )
      FusedScanGroup.resetFusedRunsForTest()
      val found = run(path, columnar = true, query)
      val seen = FusedScanGroup.clusteredRunsForTest
      seenCuts = FusedScanGroup.cutRunsForTest
      (found, run(path, columnar = false, query), seen)
    finally
      val _ = Files.deleteIfExists(path)

  private def run(path: Path, columnar: Boolean, query: String): List[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = columnar, threadPoolSize = 4))
    Sql.run(query, Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case _ => fail("expected rows")

  "a clustered key" should "group without an exchange and merge keys that cross row groups" in {
    // Seven rows a key and 30,000 rows a group: nearly every row group splits a key.
    val (found, expected, clustered) =
      both(i => i / 7L, i => i % 991 != 0, rows = 200000, group = 30000, sql)
    clustered shouldBe 1
    found shouldBe expected
  }

  it should "group under a filter that keeps part of each chunk" in {
    val query = "SELECT k, SUM(v), COUNT(*) FROM t WHERE v > 10 GROUP BY k ORDER BY k"
    val (found, expected, clustered) =
      both(i => i / 7L, _ => true, rows = 400000, group = 30000, query)
    clustered shouldBe 1
    found shouldBe expected
  }

  it should "filter a key that crosses row groups by its whole sum" in {
    // A whole key has 7 rows, and a key that a row group cuts has fewer in both parts.
    Vector("COUNT(*) >= 7", "COUNT(*) < 7", "COUNT(*) > 7", "SUM(v) > 200").foreach { having =>
      val query = s"SELECT k, SUM(v), COUNT(*) FROM t GROUP BY k HAVING $having ORDER BY k"
      val (found, expected, clustered) =
        both(i => i / 7L, i => i % 991 != 0, rows = 200000, group = 30000, query)
      withClue(s"$having: ") {
        clustered shouldBe 1
        found shouldBe expected
      }
    }
  }

  /** Each filter as SQL, and as a check of a group's sum, rows and least value. */
  private val filters = Vector[(String, (Option[Long], Long, Option[Long]) => Boolean)](
    ("COUNT(*) >= 7", (_, rows, _) => rows >= 7),
    ("COUNT(*) < 7", (_, rows, _) => rows < 7),
    ("SUM(v) > 200", (sum, _, _) => sum.exists(_ > 200)),
    ("COUNT(*) > 20", (_, rows, _) => rows > 20),
    ("MIN(v) < 0", (_, _, least) => least.exists(_ < 0)),
  )

  /**
   * How often groups were dropped early, and how often that was undone, for each filter. The rows
   * are compared with groups made here, because the row engine reads such a file the same way.
   */
  private def cuts(
      keys: Int => Long,
      present: Int => Boolean,
      rows: Int,
      by: String,
  ): Vector[(Int, Int)] =
    val groups = (0 until rows)
      .groupBy(row => Option.when(present(row))(keys(row)))
      .toVector
      .sortBy(_._1)
      .map { (key, members) =>
        val values = members.filter(_ % 13 != 0).map(row => (row % 101).toLong - 50L)
        (key, values.reduceOption(_ + _), members.size.toLong, values.minOption)
      }
    filters.map { (having, passes) =>
      val query =
        s"SELECT $by, SUM(v), COUNT(*), MIN(v) FROM t GROUP BY $by HAVING $having ORDER BY $by"
      val (found, _, _) = both(keys, present, rows, group = 30000, query)
      val expected = groups.collect {
        case (key, sum, count, least) if passes(sum, count, least) => (key, sum, count, least)
      }
      val got = found.map { cells =>
        def long(at: Int): Option[Long] = cells.lift(at).collect { case Cell.Int64(v) => v }
        val from = cells.size - 3
        (long(0), long(from), long(from + 1).getOrElse(0L), long(from + 2))
      }
      withClue(s"$by, $having: ")(got.toSet shouldBe expected.toSet)
      withClue(s"$by, $having: ")(got.size shouldBe expected.size)
      seenCuts
    }

  it should "drop the groups that fail a filter while it reads" in {
    cuts(i => i / 7L, i => i % 991 != 0, 200000, "k").distinct shouldBe Vector((1, 0))
    cuts(i => i / 7L, _ => true, 200000, "k, d").distinct shouldBe Vector((1, 0))
    // Gaps between the keys, and keys below zero.
    cuts(i => (i / 7L) * 32L - 400000L, _ => true, 200000, "k").distinct shouldBe Vector((1, 0))
  }

  it should "start again when a group that it dropped has rows elsewhere" in {
    // One row near the end of a row group, where no sample reads, has a key of the one before.
    val late = (i: Int) => if i == 178000 then 21000L else i / 7L
    cuts(late, _ => true, 200000, "k").distinct shouldBe Vector((1, 1))
    // Pairs of rows that are 40 keys apart, so that each table reaches into the next one.
    val near = (i: Int) => if i > 60000 && i % 2 == 0 then i / 7L + 40L else i / 7L
    // A sample of the first two row groups is in order, and one of the others is not.
    Vector((1, 1), (0, 0)) should contain allElementsOf cuts(near, _ => true, 200000, "k").distinct
  }

  it should "keep one key that spans whole row groups under a filter" in {
    val keys = (i: Int) => if i >= 70000 && i < 135000 then 10000L else i / 7L
    val _ = cuts(keys, _ => true, 200000, "k")
  }

  "KeyRanges.meetAtEnds" should "say whether a key in two ranges is an end of each" in {
    val random = new Random(23L)
    val seen = (0 until 2000).map { _ =>
      val ranges = Vector.fill(random.nextInt(5)) {
        val low = random.nextInt(24).toLong
        KeyRanges.Range(low, low + random.nextInt(7))
      }
      val expected = (0L until 32L).forall { key =>
        val having = ranges.filter(range => range.low <= key && key <= range.high)
        having.sizeIs < 2 || having.forall(range => key == range.low || key == range.high)
      }
      withClue(s"$ranges: ")(KeyRanges.meetAtEnds(ranges) shouldBe expected)
      expected
    }
    seen.distinct.size shouldBe 2
  }

  "a clustered key" should "stay right when the order breaks after the sample" in {
    // The first groups look clustered. The rest repeat their keys, so the merge must take over.
    val (found, expected, _) =
      both(i => (if i < 90000 then i else i % 90000) / 7L, _ => true, 270000, 30000, sql)
    found shouldBe expected
  }

  it should "come in as many partitions as an exchange makes" in {
    val rows = 120000
    val table = Dataset.fromColumns(
      Vector(
        Column.int64("k", Array.tabulate(rows)(i => i / 7L)),
        Column.int64("v", Array.tabulate(rows)(i => i % 101L)),
      ),
    )
    val path = Files.createTempFile("scarlet-clustered", ".parquet")
    try
      ParquetWriter.write(table, path, rowGroupRows = 20000)
      val fields = Vector(ColumnField("k", ColumnKind.Int64), ColumnField("v", ColumnKind.Int64))
      for
        source <- Vector(table, Dataset.fromSource(ParquetReader.source(path, fields)))
        partitions <- Vector(1, 3, 40)
      do
        EngineConfig.set(
          base.copy(columnarExecution = true, threadPoolSize = 2, defaultPartitions = partitions),
        )
        val parts = ExecutionService.get.executePartitions(source.groupColumns(0, 1).plan)
        parts.size shouldBe partitions
        parts.iterator.map(_.data.size).sum shouldBe (rows + 6) / 7
    finally
      val _ = Files.deleteIfExists(path)
  }

  it should "not be chosen when the rows start over within the file" in {
    // Each 30,000 rows run through every key, as users do within each day of a log.
    val keys = (i: Int) => (i % 30000) / 7L
    val (found, expected, clustered) = both(keys, _ => true, 300000, 100000, sql)
    clustered shouldBe 0
    found shouldBe expected
    val sample = Vector.tabulate(4) { piece =>
      val rows = Array.tabulate(4096)(row => keys(piece * 4096 + row))
      val column = Int64Column.of(rows, Validity.allValid(rows.length), rows.length)
      new ColumnBatch(Vector(LogicalType.Int64), Vector(column), rows.length)
    }
    ClusteredGroup.key(sample, Vector(0)) shouldBe Some(0)
    ClusteredGroup.follows(sample, 0, 16384L, 30000 / 7.0, 300000L) shouldBe false
    ClusteredGroup.follows(sample, 0, 16384L, 300000 / 7.0, 300000L) shouldBe true
  }

  it should "not be chosen when the row groups cover the same keys" in {
    // A sample of the first group looks like a file in key order, because the first 90,000 of the
    // 270,000 rows hold a third of them.
    val keys = (i: Int) => (i % 90000) / 7L
    val (found, expected, clustered) = both(keys, _ => true, 270000, 30000, sql)
    clustered shouldBe 0
    found shouldBe expected
  }

  it should "merge one key that spans whole row groups" in {
    val keys = (i: Int) => if i >= 70000 && i < 135000 then 10000L else i / 7L
    val (found, expected, _) = both(keys, _ => true, 200000, 30000, sql)
    found shouldBe expected
  }

  "KeyRanges.split" should "part the rows as a look at each key does" in {
    val random = new Random(7)
    (1 to 200).foreach { round =>
      val ranges = Vector.fill(random.nextInt(6)) {
        val low = random.nextInt(60).toLong
        KeyRanges.Range(low, low + random.nextInt(12))
      }
      val shared = KeyRanges.shared(ranges)
      val edges = Array(Long.MinValue, Long.MaxValue)
      val keys = Array.fill(random.nextInt(90))(random.nextInt(75).toLong - 2L) ++ edges
      if round % 2 == 0 then java.util.Arrays.sort(keys)
      val column = Int64Column.of(
        keys,
        Validity.pack(keys.length, row => row % 9 != 4),
        keys.length,
      )
      val batch = new ColumnBatch(Vector(column.logicalType), Vector(column), keys.length)
      val (alone, common) = KeyRanges.split(batch, 0, shared)
      def cells(part: ColumnBatch): Vector[Option[Long]] =
        part.columns.toVector.collect { case c: Int64Column =>
          Vector.tabulate(part.length)(row => Option.when(c.isValid(row))(c.values(row)))
        }.flatten
      val (shares, lone) = cells(batch).partition(_.forall(shared.contains))
      cells(alone) shouldBe lone
      cells(common) shouldBe shares
    }
  }

  "KeyRanges.shared" should "hold exactly the keys that two ranges cover" in {
    val random = new Random(11L)
    (0 until 400).foreach { _ =>
      val ranges = Vector.fill(random.nextInt(8)) {
        val low = random.nextInt(60).toLong
        KeyRanges.Range(low, low + random.nextInt(12))
      }
      val shared = KeyRanges.shared(ranges)
      (-2L to 75L).foreach { key =>
        withClue(s"$ranges at $key: ") {
          shared.contains(key) shouldBe
            (ranges.count(range => range.low <= key && key <= range.high) > 1)
        }
      }
    }
    KeyRanges
      .shared(Vector(KeyRanges.Range(Long.MinValue, 5L), KeyRanges.Range(5L, Long.MaxValue)))
      .contains(5L) shouldBe true
  }
