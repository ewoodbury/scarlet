package com.ewoodbury.scarlet.parquet

import java.nio.file.Path

/** The list building functions of 1676 over list columns read from Parquet, against DuckDB. */
final class TestSqlListBuildParquet1676 extends NestedAgainstDuckDb:

  private lazy val file: Path =
    val path = dir.resolve("build.parquet")
    execute(
      s"""copy (select i as id,
        case when i % 9 = 0 then null else [i % 5, i % 3] end as l,
        case when i % 7 = 0 then null else [i % 4, i % 2] end as m,
        case when i % 11 = 0 then null else [[i % 5], [i % 3]] end as pairs
      from range(0, 300) r(i)) to '$path' (format parquet, row_group_size 128)""",
    )
    path

  test("build functions over list columns") {
    same(
      file,
      "select id, list_concat(l, m) from t order by id",
      "select id, list_concat(l, NULL, m) from t order by id",
      "select id, l || m from t order by id",
      "select id, list_append(l, 99) from t order by id",
      "select id, list_append(l, NULL) from t order by id",
      "select id, list_prepend(0, l) from t order by id",
      "select id, list_prepend(NULL, l) from t order by id",
      "select id, flatten(pairs) from t order by id",
      "select id, list_resize(l, 4) from t order by id",
      "select id, list_resize(l, 1, 99) from t order by id",
      "select id, list_resize(l, NULL) from t order by id",
      "select id, list_reverse(l) from t order by id",
      "select id, repeat(l, 2) from t order by id",
    )
  }
