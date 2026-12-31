package com.ewoodbury.scarlet.parquet

import java.nio.file.Files

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.io.{CsvWriter, NdjsonWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** A union that is written as it is read has the names and types of its first side. */
class TestStreamedUnion extends NestedAgainstDuckDb:

  private lazy val path =
    val out = dir.resolve("t.parquet")
    execute(
      s"""copy (select i::int as id, (i * 2)::bigint as twice, (i % 5)::int as k, 's' || i as s
      from range(5000) r(i)) to '$out' (format parquet, row_group_size 2048)""",
    )
    out

  private def dataset(sql: String): Dataset[Row] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path)))) match
      case QueryResult.Rows(rows) => rows
      case other => fail(s"not rows: ${other.getClass.getName}")

  Vector(
    "select id, s from t where k = 1 union all select k, s from t where k = 2",
    "select id, s from t where k = 1 union all select twice, s from t where k = 2",
    "select twice as a, s as b from t union all select id, s from t",
    "select id as a from t where id < 0 union all select k from t where k = 2",
    "select id, s from t where k = 1 union all select id, cast(k as varchar) from t where k = 2",
  ).foreach { sql =>
    test(s"written: $sql") {
      val expected = duck(sql, path).sorted
      val parquet = dir.resolve("u.parquet")
      ParquetWriter.write(dataset(sql), parquet)
      run("select * from t", parquet).sorted shouldBe expected
      val json = dir.resolve("u.ndjson")
      NdjsonWriter.write(dataset(sql), json)
      val names = dataset(sql).collect().take(1).flatMap(_.fields.map(_.name)).toVector
      val keys = Files.readAllLines(json).toArray.toVector.map { line =>
        names.map(name => String.valueOf(line).contains("\"" + name + "\":"))
      }
      keys.distinct shouldBe Vector(names.map(_ => true))
      val csv = dir.resolve("u.csv")
      CsvWriter.write(dataset(sql), csv)
      Files.readAllLines(csv).size() shouldBe expected.size + 1
    }
  }
