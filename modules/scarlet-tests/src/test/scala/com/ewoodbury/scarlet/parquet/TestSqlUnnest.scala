package com.ewoodbury.scarlet.parquet

import java.nio.file.Path

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** `unnest` of a list in FROM and in the select list, against DuckDB on the same files. */
final class TestSqlUnnest extends NestedAgainstDuckDb:

  private lazy val file: Path =
    val path = dir.resolve("unnest.parquet")
    execute(s"""copy (
      select i as id, (i % 7)::int as k, 'n' || (i % 17) as name,
        case when i % 9 = 0 then null
          else list_transform(range(i % 6), lambda v: case when (v + i) % 4 = 0 then null
            else (v * 10 + i % 3)::int end) end as l,
        case when i % 10 = 0 then null
          else list_transform(range(i % 4), lambda v: 't' || (v + i % 3)) end as words,
        case when i % 8 = 0 then null
          else list_transform(range(i % 3), lambda v: range(v + 1)) end as ll,
        case when i % 6 = 0 then null
          else list_transform(range(i % 4),
            lambda v: {'pid': (v * 3 + i % 5)::bigint, 'qty': v + 1, 'tag': 'y' || i}) end as items,
        case when i % 11 = 0 then null
          else {'l': range(i % 4), 'x': i} end as s
      from range(3, 5000) r(i)
    ) to '$path' (format parquet, row_group_size 2048)""")
    path

  test("unnest in FROM") {
    same(
      file,
      "select id, x from t, unnest(l) u(x) order by id, x",
      "select id, x from t, unnest(t.l) as u(x) where x > 10 order by id, x",
      "select id, u.x from t cross join unnest(l) u(x) where id < 100 order by id, u.x",
      "select id, x from t join unnest(words) u(x) on true order by id, x",
      "select id, x from t, lateral unnest(words) u(x) order by id, x",
      "select id, u from t, unnest(l) u where u is null order by id",
      "select id, unnest from t, unnest(l) order by id, unnest",
      "select id, x from t left join unnest(l) u(x) on true order by id, x",
      "select id, x from t left join unnest(l) u(x) on true where x is null order by id",
      "select id, x from t join unnest(l) u(x) on x > k order by id, x",
      "select x, count(*), sum(id) from t, unnest(l) u(x) group by x order by x",
      "select count(*), sum(x), min(x), max(id) from t, unnest(l) u(x)",
      "select count(*) from t, unnest(l) u(x)",
      "select name, count(distinct x) from t, unnest(words) u(x) group by name order by name",
      "select id, x[1], len(x) from t, unnest(ll) u(x) order by id, x[1], len(x)",
      "select id, y from t, unnest(ll) u(x), unnest(x) w(y) order by id, y",
      "select id, x, y from t, unnest(l) a(x), unnest(words) b(y) order by id, x, y",
      "select id, x from t, unnest(s.l) u(x) order by id, x",
      "select id, x from t, unnest(ll[2]) u(x) order by id, x",
      "select z.id, x from (select id, l from t where k = 3) z, unnest(z.l) u(x) order by z.id, x",
      "select distinct x from t, unnest(l) u(x) order by x",
      "select id, x, row_number() over (partition by id order by x) from t, unnest(l) u(x)" +
        " where x is not null order by id, x",
    )
  }

  test("every column of the row and the element") {
    same(
      file,
      "select * from t, unnest(l) u(x) where id < 200 order by id, x",
      "select * from t, unnest(s.l) u(x) where id < 200 order by id, x",
    )
  }

  test("fields of elements that are structs") {
    same(
      file,
      "select id, i.pid, i.qty from t, unnest(items) i order by id, i.qty",
      "select id, i from t, unnest(items) i order by id, i.qty",
      "select id, x.qty, u.x.pid from t, unnest(items) u(x) where x.qty > 1 order by id, x.qty",
      "select i.pid, sum(i.qty * id) from t, unnest(items) i group by i.pid order by i.pid",
      "select p.name, sum(i.qty) from t join unnest(items) i on true join t p on p.id = i.pid" +
        " group by p.name order by p.name",
      "select t.id, p.name, i.qty from t, unnest(t.items) i, t p where p.id = i.pid" +
        " order by t.id, i.qty",
      "select t.id, p.name, i.qty from t join unnest(t.items) i on i.qty > 1" +
        " left join t p on p.id = i.pid order by t.id, i.qty",
      "select id, i.qty from t left join unnest(items) i on true order by id, i.qty",
    )
  }

  test("unnest in the select list") {
    same(
      file,
      "select id, unnest(l) from t order by id, unnest(l)",
      "select id, unnest(l) as x from t where k = 2 order by id, x",
      "select unnest(words) as w, count(*) from t group by w order by w",
      "select unnest(words) as w, count(*) from t group by 1 order by 1",
      "select unnest(words), count(*) from t group by unnest(words) order by 1",
      "select distinct unnest(l) as x from t order by x",
      "select id, unnest(s.l) as x from t where s.x > 100 order by id, x",
      "select w, count(*) from (select unnest(words) as w from t) z group by w order by w",
      "select x.pid, x.qty from (select id, unnest(items) as x from t) z order by id, x.qty",
      "select id, sum(x) from (select id, unnest(l) as x from t) e group by id order by id",
    )
  }

  test("a limit stops the scan and keeps the order") {
    same(
      file,
      "select id, x from t, unnest(words) u(x) limit 5",
      "select id, unnest(words) from t limit 7",
      "select id, x from t, unnest(words) u(x) order by id desc, x limit 5",
    )
  }

  test("the names of the columns") {
    def names(sql: String): Vector[String] =
      Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(file)))) match
        case QueryResult.Rows(found) =>
          found.collect().headOption.toVector.flatMap(_.fields.map(_.name))
        case QueryResult.Value(_, _) => fail(sql)
    names("select id, unnest(l) from t") shouldBe Vector("id", "unnest(l)")
    names("select id, k, u from t, unnest(l) u") shouldBe Vector("id", "k", "u")
    names("select * from (select id, s from t) z, unnest(s.l)") shouldBe
      Vector("id", "s", "unnest")
  }

  test("what is refused") {
    def refused(sql: String): String =
      intercept[RuntimeException](run(sql, file)).getMessage
    refused("select id, unnest(name) from t") should include("unnest of Utf8")
    refused("select id, unnest(l), unnest(words) from t") should include("more than one unnest")
    refused("select id, sum(k), unnest(l) from t group by id") should include("GROUP BY")
    refused("select rank() over (order by id), unnest(l) from t") should include("window")
    refused("select id, x from t left join unnest(l) u(x) on x > 1") should include("LEFT JOIN")
    refused("select x from t, unnest(l) with ordinality u(x, o)") should include("ordinality")
    refused("select x from t, range(3) u(x)") should include("a table function")
    refused("select x from t, unnest(l) t(x)") should include("already joined")
    refused("select id from t where unnest(l) = 1") should include("that function is not supported")
  }
