package com.ewoodbury.scarlet.parquet

import java.math.BigInteger

import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/**
 * Decimals of 19 through 38 digits written by DuckDB and by Scarlet: exact values at the limits,
 * nulls, dictionary and plain pages, filters and aggregates, and the discovered schema kind.
 */
final class TestParquetWideDecimalRead extends NestedAgainstDuckDb:

  private def write(name: String, sql: String): java.nio.file.Path =
    val path = dir.resolve(name)
    execute(s"COPY ($sql) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')")
    path

  test("DuckDB-written wide decimals read exactly, against DuckDB") {
    val path = write(
      "wide.parquet",
      """SELECT i::INTEGER AS id,
        |CASE i
        |  WHEN 0 THEN CAST('9999999999999999999' AS DECIMAL(19, 0))
        |  WHEN 1 THEN CAST('-9999999999999999999' AS DECIMAL(19, 0))
        |  WHEN 2 THEN CAST('0' AS DECIMAL(19, 0))
        |  WHEN 3 THEN NULL
        |  ELSE CAST('42' AS DECIMAL(19, 0))
        |END AS d19,
        |CASE i
        |  WHEN 0 THEN CAST('1234567890123456.7890' AS DECIMAL(20, 4))
        |  WHEN 1 THEN CAST('-9999999999999999.9999' AS DECIMAL(20, 4))
        |  WHEN 2 THEN NULL
        |  ELSE CAST('0.0001' AS DECIMAL(20, 4))
        |END AS d20,
        |CASE i
        |  WHEN 0 THEN CAST('9999999999999999999999999999.9999999999' AS DECIMAL(38, 10))
        |  WHEN 1 THEN CAST('-9999999999999999999999999999.9999999999' AS DECIMAL(38, 10))
        |  WHEN 2 THEN CAST('0' AS DECIMAL(38, 10))
        |  WHEN 3 THEN NULL
        |  ELSE CAST('12345678901234567890.1234567890' AS DECIMAL(38, 10))
        |END AS d38
        |FROM range(0, 9) r(i)""".stripMargin,
    )
    ParquetReader.schema(path) shouldBe Vector(
      ColumnField("id", ColumnKind.Int32),
      ColumnField("d19", ColumnKind.Decimal(19, 0)),
      ColumnField("d20", ColumnKind.Decimal(20, 4)),
      ColumnField("d38", ColumnKind.Decimal(38, 10)),
    )
    val queries = Vector(
      "select * from t order by id",
      "select id from t where d19 > 0 order by id",
      "select id from t where d20 < 0 order by id",
      "select id from t where d38 >= 0 order by id",
      "select count(*), count(d19), min(d19), max(d19), sum(d19) from t",
      "select count(d38), min(d20), max(d20), sum(d20) from t",
      "select id, d20 + 1, d38 - d38 from t order by id",
      "select d19, count(*) from t group by d19 order by d19 nulls last",
    )
    same(path, queries*)
  }

  test("a wide decimal column with many rows and row groups agrees with DuckDB") {
    val path = write(
      "wide-large.parquet",
      """SELECT i::INTEGER AS id,
        |CAST((i % 97 - 48) AS DECIMAL(38, 0)) *
        |  CAST(1000000000000000000000000000000000000 AS DECIMAL(38, 0)) +
        |  CAST(i AS DECIMAL(38, 0)) AS d
        |FROM range(0, 25000) r(i)""".stripMargin,
    )
    same(
      path,
      "select count(*), min(d), max(d), sum(id) from t",
      "select id from t where d < 0 and id % 101 = 0 order by id limit 20",
      "select id from t where d > 0 order by id limit 10",
      "select count(*) from t where d = 0",
    )
    val rows = ParquetReader
      .read(path, Vector(ColumnField("id", ColumnKind.Int32), ColumnField("d", ColumnKind.Decimal(38, 0))))
      .collect()
      .map(_.cells)
      .toVector
    rows.length shouldBe 25000
    rows.headOption.map(_.lift(1)) shouldBe Some(
      Some(
        Cell.WideDecimal(
          38,
          0,
          BigInteger.valueOf(-48L).multiply(BigInteger.TEN.pow(36)),
        ),
      ),
    )
  }

  test("Scarlet-written wide decimals read back and DuckDB reads them") {
    val path = dir.resolve("written.parquet")
    val top = 999999999999999999L
    val table = com.ewoodbury.scarlet.api.Dataset.fromColumns(
      Vector(
        com.ewoodbury.scarlet.api.Column.int32("id", Array(0, 0, 0, 1, 1, 1, 2)),
        com.ewoodbury.scarlet.api.Column.decimal(
          "d",
          18,
          2,
          Array(top, top, top, -top, -top, -5L, 125L),
        ),
      ),
    )
    val grouped = com.ewoodbury.scarlet.sql.Sql.run(
      "select id, sum(d) as w from t group by id order by id",
      Map("t" -> table),
    ) match
      case com.ewoodbury.scarlet.sql.QueryResult.Rows(found) => found
      case other => fail(s"not rows: $other")
    ParquetWriter.write(grouped, path)
    val schema = Vector(
      ColumnField("id", ColumnKind.Int32),
      ColumnField("w", ColumnKind.Decimal(38, 2)),
    )
    ParquetReader.read(path, schema).collect().map(_.cells).toVector shouldBe Vector(
      Vector(Cell.Int32(0), Cell.WideDecimal(38, 2, BigInteger.valueOf(top * 3L))),
      Vector(Cell.Int32(1), Cell.WideDecimal(38, 2, BigInteger.valueOf(-top * 2L - 5L))),
      Vector(Cell.Int32(2), Cell.Decimal(38, 2, 125L)),
    )
    same(path, "select id, w from t order by id")
  }
