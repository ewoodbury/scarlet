package com.ewoodbury.scarlet.parquet

/** Queries on wide decimals and times, where one row group has small values and others large. */
class TestWideDecimalAndTimeQueries extends NestedAgainstDuckDb:

  private def file(name: String, select: String, options: String): java.nio.file.Path =
    val path = dir.resolve(s"$name.parquet")
    execute(s"copy ($select) to '$path' (format parquet, $options)")
    path

  private val decimals = """select i::int as id,
    case when i % 13 = 0 then null
      when i < 3000 then (i % 40)::decimal(30, 2)
      else (i % 40)::decimal(30, 2) * 10000000000000000000 end as a,
    case when i % 17 = 0 then null
      when i < 6000 then (i % 7)::decimal(30, 2)
      else ((i % 7) - 3)::decimal(30, 2) * 10000000000000000000 end as b,
    ((i % 9) - 4)::decimal(38, 0) * 1000000000000000000000000000000000 as big,
    ((i % 90) - 45)::decimal(12, 3) as small
    from range(9000) r(i)"""

  private val decimalQueries = Vector(
    "select id from t where a < b order by id",
    "select id from t where a >= b order by id",
    "select id from t where a = b order by id",
    "select id from t where not (a < b) order by id",
    "select id from t where a > 5 order by id",
    "select id from t where a = 5.00 order by id",
    "select id from t where a <> 5 order by id",
    "select id from t where small = 5.000 order by id",
    "select id from t where a in (3, 7) order by id",
    "select id from t where a between 2 and 30 order by id",
    "select id from t where a is null and b > 0 order by id",
    "select a, count(*) as n from t group by a order by a",
    "select min(a), max(a), min(big), max(big), count(b) from t",
    "select sum(a), sum(small) from t where id < 5000",
    "select id, a from t order by a desc, id limit 30",
    "select x.id, y.id from t x join t y on x.a = y.b where x.id < 4000 and y.id < 200 order by 1, 2",
    "select distinct big from t order by big",
  )

  test("wide decimals, with a dictionary and without") {
    Vector(
      "dict" -> "row_group_size 2048",
      "plain" -> "row_group_size 2048, dictionary_size_limit 1",
    )
      .foreach((name, options) => same(file(name, decimals, options), decimalQueries*))
  }

  test("times") {
    val select = """select i::int as id, case when i % 11 = 0 then null
      else (time '00:00:00' + to_seconds((i * 37) % 86400)) end as moment,
      (time '00:00:00' + to_milliseconds((i % 50) * 1001)) as few from range(9000) r(i)"""
    val seconds = file("time", select, "row_group_size 2048")
    same(
      seconds,
      "select id from t where moment < time '03:00:00' order by id",
      "select id from t where moment >= few order by id",
      "select id from t where few = time '00:00:01.001' order by id",
      "select count(moment), count(distinct few) from t",
      "select id from t where moment is null order by id",
    )
  }
