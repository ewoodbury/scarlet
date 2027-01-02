package com.ewoodbury.scarlet.parquet

import java.nio.file.Path

/** The list search functions of 1675 over list columns read from Parquet, against DuckDB. */
final class TestSqlListSearchParquet1675 extends NestedAgainstDuckDb:

  private lazy val file: Path =
    val path = dir.resolve("search.parquet")
    execute(
      s"""copy (select i as id,
        case when i % 9 = 0 then null else [i % 5, i % 3, case when i % 4 = 0 then null else i end] end as l,
        case when i % 7 = 0 then null else [1, i % 5, 99] end as m,
        case when i % 11 = 0 then null else ['a', 'b' || (i % 3)] end as words
      from range(0, 300) r(i)) to '$path' (format parquet, row_group_size 128)""",
    )
    path

  test("search functions over list columns") {
    same(
      file,
      "select id, list_position(l, 1), list_position(l, id), list_position(l, null) from t order by id",
      "select id, list_position(l, 99), list_indexof(l, id % 5) from t order by id",
      "select id, list_has_any(l, m), list_has_any(l, [1]) from t order by id",
      "select id, list_has_all(l, [1, 1]), list_has_all(m, [id % 5]) from t order by id",
      "select id, list_intersect(l, [1]) from t order by id",
      "select id, list_intersect(m, [1, 2]) from t order by id",
      "select id, list_position(words, 'a'), list_has_any(words, ['b0']) from t order by id",
      "select id from t where list_has_any(l, [1]) order by id",
      "select id from t where list_has_all(l, [1]) order by id",
      "select id from t where list_position(l, 1) = 1 order by id",
    )
  }
