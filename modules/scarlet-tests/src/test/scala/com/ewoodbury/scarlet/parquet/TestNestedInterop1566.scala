package com.ewoodbury.scarlet.parquet

import java.nio.file.Path

/** DuckDB writes an untyped `[]` or `MAP {}` leaf as INT32 with logical type `UNKNOWN`. */
final class TestNestedInterop1566 extends NestedAgainstDuckDb:

  private def write(name: String, query: String): Path =
    val path = dir.resolve(name)
    execute(s"COPY ($query) TO '$path' (FORMAT PARQUET)")
    path

  test("untyped empty lists and empty maps read as empty, not as a refusal") {
    val path = write(
      "untyped.parquet",
      "SELECT i::INTEGER AS id, " +
        "CASE WHEN i % 3 = 0 THEN [] ELSE [[], [], []] END AS l, " +
        "CASE WHEN i % 2 = 0 THEN NULL ELSE MAP {} END AS m " +
        "FROM range(6) r(i)",
    )
    same(
      path,
      "select * from t order by id",
      "select id, l from t order by id",
      "select id, m from t order by id",
    )
  }
