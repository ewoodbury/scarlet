package com.ewoodbury.scarlet.execution

import java.nio.file.Files

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.SpillStore
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideFields}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** DISTINCT and set operations that do not fit in memory give the same rows through files. */
class TestSpilledDistinct extends AnyFlatSpec with SpillCheck with SqlQueryCheck:

  private val distincts = Vector(
    "select distinct id, k from t",
    "select distinct k, w from t",
    "select distinct hot from t",
    "select distinct hot, v, d, day from t",
    "select distinct x, b from t",
    "select distinct k, x, w, day, b from t",
  )

  private val counted = Vector(
    "select count(distinct w) as n, count(*) as c, sum(id) as s from t",
    "select k, count(distinct v) as n from t where k is not null group by k",
  )

  // A single key holds most rows, and a distinct count cannot be merged from partial groups.
  private val hot = Vector(
    "select hot, count(distinct w) as n, sum(v) as s from t group by hot",
  )

  // Their rows are split on the keys and counted a file at a time. A keyed group still allows
  // only one distinct count in SQL (SqlGroup), so these have none or one.
  private val several = Vector(
    "select count(distinct w) as n, count(distinct v) as m, count(*) as c, sum(id) as s from t",
    "select w, sum(x) as s, count(distinct k) as n from t where w is not null group by w",
  )

  private val sets = Vector(
    "select k, v from t union select k, v from u",
    "select x, b from t union select x, b from u",
    "select hot, w from t intersect select hot, w from u",
    "select hot, w from t except select hot, w from u",
    "select k, day from t intersect all select k, day from u",
    "select k, day from t except all select k, day from u",
    "select hot from t intersect all select hot from u",
    "select hot, b from t except all select hot, b from u",
    "select x, d, w from t intersect select x, d, w from u",
    "select x, d, w from u except select x, d, w from t",
  )

  private val all = distincts ++ counted ++ sets

  private val alone =
    Vector("v", "w", "id", "day").map(name => s"select count(distinct $name) from t")

  private def one(sql: String, input: Map[String, Dataset[Row]], conf: EngineConfig): String =
    EngineConfig.set(conf)
    val found = Sql.run(sql, input) match
      case QueryResult.Value(value, _) => value.fold("none")(_.toString)
      case QueryResult.Rows(_) => fail(s"rows: $sql")
    SpillStore.listForTest(spills) shouldBe empty
    MemoryPool.shared.usedBytes shouldBe 0L
    found

  private def same(sql: String, rows: Int, input: Map[String, Dataset[Row]]): Unit =
    val wanted = inMemory(sql, input)
    Vector((Usual, 8, true), (Tiny, 8, true), (Tiny, 1, true), (Tiny, 8, false))
      .appendedAll(Option.when(rows <= 10000)((0L, 8, true)))
      .foreach { (budget, threads, optimize) =>
        withClue(s"$sql with $budget bytes, $threads threads, optimize $optimize: ") {
          val (got, _) = spilled(sql, input, budget, threads, optimize)
          sameBag(got, wanted)
        }
      }

  private def ordered(rows: Vector[Vector[Cell]]): List[Vector[Cell]] =
    rows.sortBy(_.map(cell => s"$cell").mkString("|")).toList

  "rows that do not fit" should "be distinct and combined as in memory" in {
    val rows = 4096
    val input = tables(rows)
    (all ++ several).foreach(same(_, rows, input))
    (distincts.filterNot(_.contains("distinct hot from")) ++ sets.filterNot(
      _.contains("intersect all select hot from"),
    ) ++ several).foreach { sql =>
      // Groups that fit are merged in memory, and 2 KB holds none of these.
      withClue(s"$sql: ")(spilled(sql, input, 2L << 10)._2 should be > 0L)
    }
  }

  "small inputs" should "give the same rows at any budget" in {
    Vector(0, 1, 1025).foreach { rows =>
      val input = tables(rows)
      (all ++ several).foreach(same(_, rows, input))
    }
  }

  "a distinct count alone" should "be the same with spilling" in {
    Vector(0, 1, 1025).foreach { rows =>
      val input = tables(rows)
      alone.foreach { sql =>
        val wanted = one(sql, input, spilling(0L).copy(spillEnabled = false))
        Vector(Usual, Tiny).foreach { budget =>
          withClue(s"$sql of $rows rows with $budget bytes: ") {
            one(sql, input, spilling(budget)) shouldBe wanted
          }
        }
      }
    }
  }

  "a spilled query" should "agree with DuckDB" in {
    val input = tables(1025)
    (all ++ several).foreach { sql =>
      withClue(s"$sql: ") {
        val (got, _) = spilled(sql, input, 0L)
        // DuckDB may return a decimal with another scale or width, so compare it as text in one
        // numeric spelling. DuckConformance reads a DuckDB DATE as Int32 epoch days.
        val duck = DuckConformance.query(sql, input)
        def plain(rows: Vector[Vector[Cell]]) = ordered(rows.map(_.map {
          case Cell.Decimal(_, scale, unscaled) =>
            Cell.Utf8(
              java.math.BigDecimal.valueOf(unscaled, scale).stripTrailingZeros.toPlainString,
            )
          case Cell.Int32(value) => Cell.Int64(value.toLong)
          // DuckConformance reads a DuckDB DATE as Int32 epoch days; Scarlet keeps a Date cell.
          case Cell.Date(days) => Cell.Int64(days.toLong)
          case cell => cell
        }))
        plain(got).size shouldBe duck.size
        plain(got)
          .zip(plain(duck.toVector))
          .filter((a, b) => !sameRows(List(a), List(b)))
          .take(3) shouldBe empty
      }
    }
  }

  "a hot key with a distinct count" should "be the same with spilling" in {
    val input = tables(4096)
    hot.foreach { sql =>
      val wanted = inMemory(sql, input)
      sameBag(spilled(sql, input, Usual)._1, wanted)
      val (got, files) = spilled(sql, input, Tiny)
      withClue(s"$sql wrote $files bytes: ")(sameBag(got, wanted))
    }
  }

  "distinct rows of a file" should "be found while it is read" in {
    val rows = 4096
    val path = Files.createTempFile("scarlet-distinct", ".parquet")
    try
      ParquetWriter.write(rowsOf(rows, 0), path, rowGroupRows = 1024)
      val held = tables(rows)
      val fields = WideFields.known(held("t").plan).getOrElse(fail("no fields"))
      def input = Map("t" -> Dataset.fromSource(ParquetReader.source(path, fields)))
      (distincts ++ counted).foreach { sql =>
        val wanted = inMemory(sql, held)
        Vector(8 -> Tiny, 8 -> Usual).foreach { (threads, budget) =>
          withClue(s"$sql with $budget bytes, $threads threads: ") {
            sameBag(spilled(sql, input, budget, threads)._1, wanted)
          }
        }
      }
    finally
      val _ = Files.deleteIfExists(path)
  }

  "a memory limit" should "refuse a distinct without spilling, and not with it" in {
    val input = tables(20000)
    val sql = "select distinct x, b from t"
    val wanted = inMemory(sql, input)
    def limited(limit: Long, conf: EngineConfig) =
      EngineConfig.set(conf)
      dataset(sql, input)
        .collect(QueryOptions(memoryLimitBytes = Some(limit)))
        .toVector
        .map(_.cells)
    def refused(limit: Long): Boolean =
      try
        sameBag(limited(limit, spilling(Usual).copy(spillEnabled = false)), wanted)
        false
      catch case _: MemoryLimitExceededException => true
    val limit = Vector(1L << 20, 1L << 19, 1L << 18, 1L << 17, 1L << 16, 1L << 15, 1L << 14)
      .find(refused)
      .getOrElse(fail("never refused"))
    sameBag(limited(limit, spilling(Usual)), wanted)
  }

  "a stopped distinct or set operation" should "leave no file and no reservation" in {
    val input = tables(20000)
    Vector(
      "select distinct k, x, w, day, b from t",
      "select k, day from t except all select k, day from u",
      "select k, v from t union select k, v from u",
    ).foreach(leavesNothing(_, input))
  }
