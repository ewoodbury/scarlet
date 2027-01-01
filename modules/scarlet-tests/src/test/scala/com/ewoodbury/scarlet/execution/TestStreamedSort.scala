package com.ewoodbury.scarlet.execution

import java.nio.file.Files

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.columnar.internal.{
  ColumnBatch,
  DictUtf8Column,
  Float64Column,
  Int32Column,
  Int64Column,
}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{WideColumns, WideInput}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}

/** A sort or a window over a file that does not fit in memory sorts it while it is read. */
class TestStreamedSort extends AnyFlatSpec with SpillCheck:

  private val rows = 120000
  private lazy val dir = Files.createTempDirectory("scarlet-streamed-sort")

  private def columns = Vector(
    WideInput.ints("id", Array.tabulate(rows)(identity)),
    WideInput.nullableInts(
      "k",
      Array.tabulate(rows)(i => (i * 7919L % 997L).toInt),
      Array.tabulate(rows)(_ % 13 != 0),
    ),
    WideInput.nullableStrings(
      "w",
      Array.tabulate(rows)(i => s"wört ${i * 31L % 90001L}"),
      Array.tabulate(rows)(_ % 19 != 0),
    ),
    WideInput.doubles("x", Array.tabulate(rows)(i => (i % 2003) * 0.25)),
  )

  private lazy val file =
    val path = dir.resolve("t.parquet")
    ParquetWriter.write(DatasetPlans.ofColumns(columns, 1), path, rowGroupRows = 9000)
    path

  private def table: Map[String, Dataset[Row]] =
    Map("t" -> Dataset.fromSource(ParquetReader.source(file, WideColumns(columns).fields)))

  override def afterAll(): Unit =
    Files.deleteIfExists(file)
    Files.deleteIfExists(dir)
    super.afterAll()

  private def same(sql: String): Unit = withClue(s"$sql: ") {
    val wanted = inMemory(sql, table)
    wanted.size should be > 0
    val (small, files) = spilled(sql, table, Tiny)
    files should be > 1L
    small shouldBe wanted
    spilled(sql, table, Usual * 64L) shouldBe ((wanted, 0L))
  }

  "a sort of a file" should "give the same order through runs" in {
    same("select id, k, w, x from t order by w, id")
    same("select id, w from t order by k desc, id")
    same("select id, x * 2 as y from t where k > 300 order by x desc, id")
  }

  it should "keep the input order of equal keys" in same("select k, id from t order by k")

  it should "put nulls where the query asks" in {
    same("select id, k from t order by k nulls first, id")
    same("select id, k, w from t order by k desc nulls last, w nulls first, id")
    same("select id, k from t order by k nulls first, id limit 20000")
  }

  it should "stop at its limit" in {
    same("select id, w from t order by w desc, id limit 50000")
    same("select id, w from t order by w, id limit 10 offset 70000")
  }

  it should "sort what a filter leaves of nothing" in {
    spilled("select id, w from t where id < 0 order by w", table, Tiny)._1.isEmpty shouldBe true
  }

  "a window over a file" should "give the same rows through runs" in {
    same("select id, row_number() over (partition by k order by w, id) as n from t order by id")
    same("select id, sum(id) over (partition by k order by id) as s from t order by id")
    same("select id, lag(w) over (order by id) as p from t order by id")
    same("select id, count(*) over (partition by k) as c from t where x > 10 order by id")
  }

  "a file larger than the memory of its query" should "be sorted and ranked" in {
    // The rows alone take more than this, so they can only have been read a part at a time.
    val options = QueryOptions(memoryLimitBytes = Some(6L << 20))
    Vector(
      "select id, k, w, x from t order by w, id limit 20",
      "select id, n from (select id, row_number() over (partition by k order by w, id) as n from t) s where n = 3",
    ).foreach { sql =>
      withClue(s"$sql: ") {
        val wanted = inMemory(sql, table).size
        inQuery(sql, table, options, spilling(1L << 20)) { (query, run) =>
          run().iterator.map(_.length).sum shouldBe wanted
          query.memory.highWaterBytes should be <= (6L << 20)
        }
      }
    }
  }

  it should "split a row group whose sort does not fit the query limit" in {
    // One batch of integers decodes in well under this. Sorting the whole batch reserves more,
    // so an uncut first piece throws and a cut one does not.
    val limit = 1L << 18
    val n = 8000
    val columns = Vector(
      WideInput.ints("id", Array.tabulate(n)(identity)),
      WideInput.ints("k", Array.tabulate(n)(i => i * 3)),
      WideInput.doubles("x", Array.tabulate(n)(_.toDouble)),
    )
    val path = dir.resolve("tight.parquet")
    ParquetWriter.write(DatasetPlans.ofColumns(columns, 1), path, rowGroupRows = n)
    val tight =
      Map("t" -> Dataset.fromSource(ParquetReader.source(path, WideColumns(columns).fields)))
    val options = QueryOptions(memoryLimitBytes = Some(limit))
    val ordered = "select id, k, x from t order by k, id limit 20"
    try
      withClue(s"$ordered: ") {
        val wanted = inMemory(ordered, tight)
        inQuery(ordered, tight, options, spilling(1L << 16)) { (query, run) =>
          run().iterator.flatMap(rowsOf).toVector shouldBe wanted
          query.memory.highWaterBytes should be <= limit
        }
      }
    finally
      val _ = Files.deleteIfExists(path)
  }

  "a streamed sort that stops early" should "leave no files" in {
    leavesNothing("select id, k, w, x from t order by w, id", table)
  }

  private def rowsOf(batch: ColumnBatch): Vector[Vector[Cell]] =
    Vector.tabulate(batch.length) { row =>
      batch.columns.map { column =>
        if !column.isValid(row) then Cell.Null
        else
          column match
            case values: Int32Column => Cell.Int32(values.values(row))
            case values: Int64Column => Cell.Int64(values.values(row))
            case values: Float64Column => Cell.Float64(values.values(row))
            case values: DictUtf8Column => Cell.Utf8(values.texts(values.codes(row)))
            case other => fail(s"unexpected ${other.logicalType}")
      }.toVector
    }
