package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.io.{CsvWriter, NdjsonWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** A writer takes the rows of a query as they are made, and does not need all of them in memory. */
final class TestStreamedWrite extends NestedAgainstDuckDb:

  private val Rows = 600000

  private lazy val big: Path =
    val path = dir.resolve("big.parquet")
    execute(s"""copy (select i::bigint as id, (i % 97)::int as k, (i / 4)::double as x,
      'text ' || (i % 5003) as s, [i % 7, i % 3]::int[] as l,
      case when i % 11 = 0 then null else i % 50 end::int as n
      from range($Rows) r(i)) to '$path' (format parquet, row_group_size 60000)""")
    execute(s"create view t as select * from read_parquet('$path')")
    path

  private def dataset(sql: String, limit: Long): Dataset[Row] =
    val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(big)))
    Sql.run(sql, tables, Seq.empty, QueryOptions(memoryLimitBytes = Some(limit))) match
      case QueryResult.Rows(rows) => rows
      case other => fail(s"unexpected $other")

  private def number(sql: String): Long =
    val statement = connection.createStatement()
    try
      val result = statement.executeQuery(sql)
      result.next() shouldBe true
      result.getLong(1)
    finally statement.close()

  /** The file has the rows of the query, in DuckDB's eyes, and in the same order. */
  private def written(sql: String, limit: Long): Unit =
    val out = Files.createTempFile(dir, "out", ".parquet")
    ParquetWriter.write(dataset(sql, limit), out)
    withClue(s"$sql\n") {
      number(s"""select count(*) from
        (select row_number() over () as at, * from ($sql)) a full join
        (select row_number() over () as at, * from read_parquet('$out')) b
        on a = b where a.at is null or b.at is null""") shouldBe 0L
      number(s"select count(*) from read_parquet('$out')") shouldBe
        number(s"select count(*) from ($sql)")
    }

  private val streamed = Vector(
    "select * from t",
    "select id, x * 2 as y, s from t where k < 60",
    "select id, unnest(l) as v from t where k = 5",
    "select id, s from t where k < 40 union all select id, s from t where k >= 40",
  )

  test("a result is written that does not fit in the memory limit") {
    val limit = 24L << 20
    streamed.filterNot(_.contains("unnest")).foreach { sql =>
      withClue(s"$sql\n") {
        intercept[MemoryLimitExceededException](dataset(sql, limit).collect().size)
      }
    }
    streamed.foreach(written(_, limit))
  }

  test("a result that has to be complete first") {
    Vector(
      "select k, count(*) as c, sum(x) as y from t group by k order by k",
      "select id, s from t where k = 3 order by id desc",
      "select id, s from t where k < 9 limit 20000",
      "select a.id, b.s from t a join t b on a.id = b.id where a.k = 1 and b.k = 1 order by a.id",
    ).foreach(written(_, 512L << 20))
  }

  test("CSV and NDJSON") {
    val sql = "select id, x, s, n from t where k < 90"
    val limit = 24L << 20
    val csv = dir.resolve("out.csv")
    CsvWriter.write(dataset(sql, limit), csv)
    val json = dir.resolve("out.ndjson")
    NdjsonWriter.write(dataset(sql, limit), json)
    Vector(s"read_csv('$csv', header = true)", s"read_ndjson('$json')").foreach { file =>
      withClue(s"$file\n") {
        number(s"""select count(*) from ($query except all
          select id::bigint, x::double, s, n::int from $file)""") shouldBe 0L
        number(s"select count(*) from $file") shouldBe number(s"select count(*) from ($sql)")
      }
    }
  }

  test("a failure leaves no file, and the row limit counts what is written") {
    val out = dir.resolve("none.parquet")
    val options = QueryOptions(maxResultRows = Some(100000L))
    val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(big)))
    Sql.run("select id from t", tables, Seq.empty, options) match
      case QueryResult.Rows(rows) =>
        intercept[RowLimitExceededException](ParquetWriter.write(rows, out))
      case other => fail(s"unexpected $other")
    Files.exists(out) shouldBe false
  }
