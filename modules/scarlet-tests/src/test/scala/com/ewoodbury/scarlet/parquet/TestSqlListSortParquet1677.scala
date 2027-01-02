package com.ewoodbury.scarlet.parquet

import java.nio.file.Path

/** The list sort and distinct functions of 1677 over list columns read from Parquet, against DuckDB. */
final class TestSqlListSortParquet1677 extends NestedAgainstDuckDb:

  private lazy val file: Path =
    val path = dir.resolve("sort.parquet")
    execute(
      s"""copy (select i as id,
        case when i % 9 = 0 then null else [i % 5, i % 3, case when i % 4 = 0 then null else i end] end as l,
        case when i % 7 = 0 then null else [i % 4, i % 2, i % 4] end as m
      from range(0, 300) r(i)) to '$path' (format parquet, row_group_size 128)""",
    )
    path

  test("sort and distinct functions over list columns") {
    same(
      file,
      "select id, list_sort(l) from t order by id",
      "select id, list_sort(l, 'DESC') from t order by id",
      "select id, list_sort(l, 'DESC', 'NULLS FIRST') from t order by id",
      "select id, list_reverse_sort(l) from t order by id",
      "select id, list_distinct(m) from t order by id",
      "select id, list_unique(l) from t order by id",
    )
  }
