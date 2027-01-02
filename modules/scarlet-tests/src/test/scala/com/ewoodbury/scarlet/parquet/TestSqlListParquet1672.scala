package com.ewoodbury.scarlet.parquet

/**
 * Assignment 1672: list literals, list_value/list_pack, and list casts over nested Parquet
 * columns, against DuckDB reading the same file. Every query runs on the columnar path, the row
 * engine, and with spilling on.
 */
final class TestSqlListParquet1672 extends NestedAgainstDuckDb:

  test("scalar lists") {
    val scalars = resource("list-scalars.parquet")
    same(
      scalars,
      "select id, l from t order by id",
      "select id, list_value(l, l) from t order by id",
      "select id, list_value(l, NULL) from t order by id",
      "select id, cast(l as varchar) from t order by id",
      "select id, cast(l as bigint[]) from t order by id",
      "select id, cast(l as varchar[]) from t order by id",
      "select id, cast(l as int[]) from t order by id",
    )
  }

  test("nested lists") {
    val lists = resource("list-list.parquet")
    same(
      lists,
      "select id, list_value(ll, ll) from t order by id",
      "select id, cast(ll as varchar) from t order by id",
      "select id, cast(ll as int[][]) from t order by id",
    )
  }

  test("lists of structs") {
    val structs = resource("list-struct.parquet")
    same(
      structs,
      "select id, list_value(l, l) from t order by id",
      "select id, cast(l as varchar) from t order by id",
    )
  }

  test("lists of maps") {
    val maps = resource("list-maps.parquet")
    same(
      maps,
      "select id, cast(lm as varchar) from t order by id",
      "select id, list_value(lm, NULL) from t order by id",
    )
  }

  test("list_value over struct and map columns") {
    same(
      resource("struct-scalars.parquet"),
      "select id, list_value(a, a) from t order by id",
      "select id, cast(list_value(a, a) as varchar) from t order by id",
    )
    same(
      resource("map-scalar.parquet"),
      "select id, list_value(m, m) from t order by id",
    )
  }
