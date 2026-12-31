package com.ewoodbury.scarlet.io

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1098: CSV and NDJSON files larger than one read chunk — 200,000 rows read 1,000 rows
 * at a time, with quoted fields containing commas, doubled quotes and embedded newlines, NULLs in
 * `v` and `f`, an empty string every 997 rows, and a file of about 16 MiB, so records cross the
 * readers' 64 KiB parse buffers many times. Every agreeing query is checked against DuckDB's own
 * answer on the same file.
 */
final class TestTextReadersLargeFiles1098 extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  override def beforeAll(): Unit =
    super.beforeAll()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    val _ = generated

  override def afterAll(): Unit =
    try
      Files.deleteIfExists(generated._1)
      Files.deleteIfExists(generated._2)
      Files.deleteIfExists(generated._3)
      Files.deleteIfExists(generated._3)
    finally super.afterAll()

  private lazy val generated: (Path, Path, Path) =
    val dir = Files.createTempDirectory("scarlet-text-1098")
    val csv = dir.resolve("data.csv")
    val nd = dir.resolve("data.ndjson")
    Files.write(
      csv,
      ("id,v,txt,f\n" + (0 until Rows).map(csvLine).mkString("\n") + "\n")
        .getBytes(StandardCharsets.UTF_8),
    )
    Files.writeString(nd, (0 until Rows).map(ndLine).mkString("\n") + "\n", StandardCharsets.UTF_8)
    (csv, nd, dir)

  private lazy val csv: Path = generated._1
  private lazy val nd: Path = generated._2

  private val Rows = 200_000

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
    ColumnField("txt", ColumnKind.Utf8),
    ColumnField("f", ColumnKind.Float64),
  )

  private def txtFor(i: Int): String =
    if i % 1000 == 0 then s"row,$i,\"quoted\"\nsecond line"
    else if i % 997 == 0 then ""
    else s"row-$i-${"x" * (i % 37)}"

  private def csvLine(i: Int): String =
    val escaped = txtFor(i).replace("\"", "\"\"")
    val v = if i % 7 == 0 then "" else (i * 3).toString
    val f = if i % 11 == 0 then "" else s"${(i % 97) / 10.0}"
    s"""$i,$v,"$escaped",$f"""

  private def ndLine(i: Int): String =
    val txt = txtFor(i).replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n")
    val v = if i % 7 == 0 then "null" else (i * 3).toString
    val f = if i % 11 == 0 then "null" else s"${(i % 97) / 10.0}"
    s"""{"id":$i,"v":$v,"txt":"$txt","f":$f}"""

  private def duckReader(path: Path, kind: String): String =
    if kind == "csv" then
      s"""read_csv('${path.toString}', auto_detect=false, header=true, columns={'id': 'INTEGER', 'v': 'INTEGER', 'txt': 'VARCHAR', 'f': 'DOUBLE'}, nullstr='')"""
    else
      s"""read_json('${path.toString}', auto_detect=false, columns={'id': 'INTEGER', 'v': 'INTEGER', 'txt': 'VARCHAR', 'f': 'DOUBLE'})"""

  private def duckRows(path: Path, kind: String, sql: String): List[Vector[Cell]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val rs = statement.executeQuery(sql.replace("from t", s"from ${duckReader(path, kind)}"))
        try
          val cols = rs.getMetaData.getColumnCount
          def loop(acc: List[Vector[Cell]]): List[Vector[Cell]] =
            if rs.next() then
              val row = Vector.tabulate(cols) { i =>
                val value = rs.getObject(i + 1)
                if rs.wasNull() then Cell.Null
                else
                  value match
                    case v: java.lang.Integer => Cell.Int32(v.intValue())
                    case v: java.lang.Long => Cell.Int64(v.longValue())
                    case v: java.math.BigInteger => Cell.Int64(v.longValueExact())
                    case v: java.lang.Double => Cell.Float64(v.doubleValue())
                    case v: java.lang.Boolean => Cell.Bool(v.booleanValue())
                    case _ => Cell.Utf8(rs.getString(i + 1))
              }
              loop(row :: acc)
            else acc
          loop(List.empty).reverse
        finally rs.close()
      finally statement.close()
    finally connection.close()

  private def scarletRows(path: Path, kind: String, sql: String): List[Vector[Cell]] =
    val source =
      if kind == "csv" then CsvReader.source(path, schema, 1000)
      else NdjsonReader.source(path, schema, 1000)
    Sql.run(sql, Map("t" -> Dataset.fromSource(source))) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case QueryResult.Value(value, _) => List(Vector(Cell.Int64(value.getOrElse(0L))))

  private def agree(kind: String, path: Path, sql: String): Unit =
    scarletRows(path, kind, sql) shouldBe duckRows(path, kind, sql)

  private def both(sql: String): Unit =
    agree("csv", csv, sql)
    agree("ndjson", nd, sql)

  "counts and aggregates" should "match DuckDB over the whole file" in {
    both("select count(*), count(v), count(f), sum(v), min(id), max(id) from t")
    both("select count(*) from t where v is null")
    both("select count(*) from t where f is null")
    both("select count(*) from t where txt = ''")
  }

  "quoted fields crossing chunk boundaries" should "round trip, commas and quotes included" in {
    both("select id, v, txt, f from t where id = 1000")
    both("select id, v, txt, f from t where id = 0")
    both("select id, v, txt, f from t where id = 997")
    both("select id, v, txt, f from t where id in (0, 999, 199999)")
  }

  "filters" should "match DuckDB" in {
    both("select id from t where v > 599990 order by id")
    both("select sum(v), count(*) from t where id % 10 = 0")
    both("select count(*) from t where txt like 'row-%'")
    both("select id, v, txt, f from t order by id limit 5")
    both("select id, v, txt, f from t order by id desc limit 5")
  }

  "an empty file" should "answer counts with no rows" in {
    val emptyDir = Files.createTempDirectory("scarlet-text-1098-empty")
    try
      val emptyCsv = emptyDir.resolve("empty.csv")
      Files.writeString(emptyCsv, "id,v,txt,f\n", StandardCharsets.UTF_8)
      val emptyNd = emptyDir.resolve("empty.ndjson")
      Files.writeString(emptyNd, "", StandardCharsets.UTF_8)
      agree("csv", emptyCsv, "select count(*), count(v), count(f) from t")
      agree("ndjson", emptyNd, "select count(*), count(v), count(f) from t")
      agree("csv", emptyCsv, "select id, v, txt, f from t")
      agree("ndjson", emptyNd, "select id, v, txt, f from t")
    finally
      Files.deleteIfExists(emptyDir.resolve("empty.csv"))
      Files.deleteIfExists(emptyDir.resolve("empty.ndjson"))
      Files.deleteIfExists(emptyDir)
  }
