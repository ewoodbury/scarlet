package com.ewoodbury.scarlet.parquet

import java.nio.file.Path

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{QueryOptions, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql, SqlParam}

/** SQL that reads inside structs, lists and maps, against DuckDB on the same files. */
final class TestSqlNestedAccess extends NestedAgainstDuckDb:

  private lazy val file: Path =
    val path = dir.resolve("access.parquet")
    execute(s"""copy (
      select i as id, (i % 7)::int as k,
        case when i % 11 = 0 then null else {
          'a': case when i % 5 = 0 then null else (i % 13)::int end,
          'name': 'n' || (i % 17),
          'deep': {'x': i * 10, 'd': (i / 4)::decimal(12, 2), 'l': [i, i + 1]}
        } end as s,
        case when i % 9 = 0 then null
          else list_transform(range(i % 6), lambda v: case when (v + i) % 4 = 0 then null
            else (v * 10 + i % 3)::int end) end as l,
        case when i % 10 = 0 then null
          else list_transform(range(i % 4), lambda v: 't' || (v + i % 3)) end as words,
        case when i % 8 = 0 then null
          else list_transform(range(i % 3), lambda v: range(v + 1)) end as ll,
        case when i % 6 = 0 then null
          else list_transform(range(i % 4), lambda v: {'x': v, 'y': 'y' || i}) end as ls,
        case when i % 7 = 0 then null
          else map_from_entries(list_transform(range(i % 5),
            lambda v: {'k': 'k' || v, 'v': case when v = 2 then null else v * i end})) end as m,
        case when i % 7 = 1 then null
          else map([1, 2, i], ['one', 'two', 'i' || i]) end as mi,
        (i % 5 - 2)::int as pos
      from range(3, 5000) r(i)
    ) to '$path' (format parquet, row_group_size 2048)""")
    path

  test("fields of structs") {
    same(
      file,
      "select id, s.a, s.name, s.deep.x, s.deep.d, s.deep.l, s.deep from t order by id",
      "select id, t.s.a, t.s.deep.x, S.NAME, s['name'], s.deep['x'] from t order by id",
      "select id from t where s.a > 5 order by id",
      "select id, s.a + 1, s.deep.x * 2, upper(s.name) from t where s.name like 'n1%' order by id",
      "select id, s.deep.d + 0.5 from t where s.deep.d between 10 and 20 order by id",
      "select id from t where s.a is null order by id",
      "select id from t where s.a in (1, 2, 3) and s.name <> 'n3' order by id",
      "select id, case when s.a > 5 then s.name else 'none' end from t order by id",
      "select id, (s).a, (s.deep).x, struct_extract(s, 'a') from t order by id",
      "select id, coalesce(s.a, -1), cast(s.a as bigint), extract(year from date '2020-02-03')" +
        " from t order by id",
      "select id, s.deep.l[1], s.deep.l[-1] from t order by id",
      "select a.id, a.s.a, b.s.name from t a join t b on a.id = b.id where b.s.a = 3 order by a.id",
      "select x.id, x.a from (select id, s.a from t where id < 100) x order by x.id",
      "select id, i.x from (select id, s.deep as i from t) z where i.x > 100 order by id",
    )
  }

  test("elements of lists") {
    same(
      file,
      "select id, l[1], l[2], l[-1], l[0], l[99], l[-99], words[2] from t order by id",
      "select id, l[pos], l[id % 4], l[pos + 1], l[k] from t order by id",
      "select id, l[null], ll[1], ll[2][1], ll[2][-1], ls[1], ls[1]['x'], (ls[2]).y" +
        " from t order by id",
      "select id, list_extract(l, 2), array_extract(l, -1), list_element(words, 1)" +
        " from t order by id",
      "select id from t where l[1] = 10 order by id",
      "select id from t where words[1] = 't1' and l[2] is not null order by id",
      "select id, len(l), length(l), array_length(l), cardinality(l), len(ll[2]), len(words)" +
        " from t order by id",
      "select id from t where len(l) > 3 order by id",
      "select id, l[len(l)] from t order by id",
      "select id, list_contains(l, 10), array_contains(l, pos), list_has(words, 't2')," +
        " array_has(l, 11), list_contains(l, null) from t order by id",
      "select id from t where list_contains(words, 't1') order by id",
      "select id from t where not list_contains(l, 20) order by id",
      "select id, list_contains(l, id), list_contains(ll[1], 0) from t order by id",
    )
  }

  test("values of maps") {
    same(
      file,
      "select id, m['k1'], m['k2'], m['none'], cardinality(m) from t order by id",
      "select id, mi[1], mi[2], mi[id], mi[id + 1], mi[pos] from t order by id",
      "select id from t where m['k1'] > 100 order by id",
      "select id, m['k' || pos] from t order by id",
      "select id, m[null] from t order by id",
      "select sum(m['k3']), count(m['k3']), max(mi[2]) from t",
    )
  }

  test("grouping, sorting, windows and DISTINCT by a value inside") {
    same(
      file,
      "select s.a, count(*), sum(s.deep.x) from t group by s.a order by s.a nulls last",
      "select s.a, count(*) as n from t group by s.a having count(*) > 100 and s.a > 3" +
        " order by s.a",
      "select s.a, k, sum(l[1]) from t group by s.a, k order by s.a nulls first, k",
      "select k as z, count(*) from t group by k having count(*) > 100 and k > 3 order by k",
      "select s.a + 1, count(*) from t group by s.a + 1 order by 1 nulls last",
      "select s.a as g, count(*) from t group by g order by g nulls last",
      "select s.a, count(*) from t group by 1 order by 2 desc, 1 nulls last",
      "select count(distinct s.a), avg(s.deep.x), min(s.name), count(distinct l[1]) from t",
      "select sum(s.a) + 1, max(l[1]) - min(l[1]) from t",
      "select count(*) filter (where s.a > 3) from t",
      "select k, sum(len(l)) from t group by k order by k",
      "select len(l), count(*) from t group by len(l) order by len(l) nulls last",
      "select l[1], count(*) from t group by l[1] order by l[1] nulls last",
      "select words[1], count(*) from t group by words[1] order by count(*) desc, 1 nulls last",
      "select distinct s.a from t order by s.a nulls last",
      "select distinct s.a, l[1] from t order by l[1] nulls last, s.a nulls last",
      "select id from t order by s.name nulls last, s.a desc nulls last, id limit 50",
      "select id, s.a from t order by s.a nulls first, id limit 20 offset 5",
      "select id, row_number() over (partition by s.a order by s.deep.x, id) from t order by id",
      "select id, sum(l[1]) over (partition by s.name order by id) from t order by id",
      "select id, sum(s.a) over w from t window w as (partition by s.name order by id) order by id",
    )
  }

  test("joins and subqueries on a value inside") {
    same(
      file,
      "select a.id, b.id from (select id, s.a as v from t where id < 60) a" +
        " join (select id, s.a as v from t where id < 40) b on a.v = b.v order by 1, 2",
      "select id from t where s.a in (select l[1] from t where id < 50) order by id",
      "select id from t where s.deep.x > (select avg(s.deep.x) from t) order by id",
      "select a.id, b.id from t a join t b on a.s.a = b.l[2] where a.id < 60 and b.id < 90" +
        " order by 1, 2",
      "select a.id, b.id from t a left join t b on a.s.deep.x = b.id where a.id < 700 order by 1",
      "select a.id, b.id from t a, t b where a.s.deep.x = b.id and a.id < 100 order by 1",
      "select id from t where exists (select 1 from t u where u.id = t.k and u.s.a > 3) order by id",
      "select id from t where exists (select 1 from t u where u.id = t.s.a) order by id",
      "select id, (select max(u.s.a) from t u where u.k = t.k) from t order by id",
      "select id from t where id in (select u.s.deep.x from t u where u.l[1] = 1) order by id",
      "select id from t where s.a not in (select u.l[1] from t u where u.l[1] > 1) order by id",
      "select id from t where exists (select * from t u where u.s.deep.x = t.s.a) order by id",
      "select id from t where not exists (select 1 from t u where u.id = t.l[2] and u.l[1] > 0)" +
        " order by id",
      "select id, (select count(*) from t u where u.k = t.s.a) from t order by id",
      "select x.id, x.s.a, b.id from (select id, s from t where id < 90) x join t b" +
        " on x.s.a = b.id and b.s.deep.x > 40 order by 1",
      "select a.id, count(*) from t a join t b on a.s.a = b.s.a where a.s.name = 'n4'" +
        " and b.l[1] = 1 group by a.id order by a.id",
      "select a.id from t a join t b on a.s.a = b.id join t c on b.s.a = c.id" +
        " where c.words[1] = 't1' order by a.id",
      "select a.id, b.id from t a full join t b on a.s.deep.x = b.id" +
        " order by 1 nulls last, 2 nulls last",
      "select s.a from t where id < 20 union all select l[1] from t where id < 20 order by 1 nulls last",
    )
  }

  test("comma joins on a value inside") {
    same(
      file,
      "select a.id, b.id from t a, t b where a.s.a = b.id - 5 and a.id < 60 order by 1, 2",
      "select a.id, a.s.a, m.top from t a, (select max(s.a) as top from t) m" +
        " where a.s.a = m.top - 1 order by a.id",
      "select a.id, e.v from t a, unnest(a.l) e(v), t b where e.v = b.id - 3 and a.id < 40" +
        " order by 1, 2",
      "select a.id from t a where a.id < 60 and exists (select 1 from t b, unnest(b.l) e(v)" +
        " where e.v = a.id) order by 1",
    )
  }

  test("EXISTS over tables with columns of the same names") {
    val conditions = Vector(
      "b.id = c.id - 1 and b.pos = a.k",
      "b.id = c.id - 1 and c.pos = a.k",
      "b.id = c.id - 1 and c.k = a.k and b.id < 9",
      "c.pos = a.k and b.id = c.id - 1 and b.k = 2",
      "b.id = c.id - 1 and b.s.a = a.k",
      "b.id = c.id - 1 and c.s.a = a.k and b.id < 40",
      "b.id = c.id - 1 and b.s.a > 3 and c.pos = a.k and c.id < 30",
      "b.id = c.id - 1 and c.k = a.k and c.id < 8 and b.k > 3",
      "b.id = c.id and c.k = a.k and b.id < 6",
      "b.id = c.id - 1 and c.k = a.k and c.id <> a.id and b.id < 9",
    )
    val queries = conditions.flatMap { condition =>
      Vector("exists (select *", "exists (select 1", "not exists (select b.id").map { start =>
        s"select a.id from t a where a.id < 90 and $start from t b, t c where $condition) order by 1"
      }
    }
    same(file, queries*)
    same(
      file,
      "select a.id from t a where a.id < 60 and exists (select 1 from t b, t c, t d" +
        " where b.id = c.id and c.id = d.id - 1 and d.k = a.k and b.id < 6) order by 1",
    )
    // The inner table hides the outer one of its name, so nothing here reads the outer row.
    refusal(
      "select a.id from t a where exists (select 1 from t a, t c where a.id = c.id - 1)",
    ) should include("exists needs one outer column")
  }

  test("boolean fields and elements as conditions") {
    val flags = dir.resolve("flags.parquet")
    execute(
      s"""copy (select i as id, {'on': case when i % 3 = 0 then null else i % 2 = 0 end} as s,
      [i % 2 = 0, null] as l from range(50) r(i)) to '$flags' (format parquet)""",
    )
    same(
      flags,
      "select id from t where s.on order by id",
      "select id from t where not s.on order by id",
      "select id from t where s.on = false and id > 7 order by id",
      "select id from t where l[1] or s.on order by id",
      "select id from t where l[1] = true order by id",
      "select id from t where l[2] is null and s.on <> true order by id",
    )
  }

  test("grouping sets, set operations, WITH and EXPLAIN") {
    same(
      file,
      "select s.a, k, count(*) from t group by rollup (s.a, k)" +
        " order by 1 nulls last, 2 nulls last, 3",
      "select s.a, l[1], sum(id) from t group by grouping sets ((s.a), (l[1]))" +
        " order by 1 nulls last, 2 nulls last, 3",
      "select s.a from t intersect select l[1] from t order by 1 nulls last",
      "select x from (with z as (select s.a as x, id from t) select x from z where id < 50) y" +
        " order by x nulls last",
    )
    Sql.explain("select s.a from t where l[1] = 1", tables) should include("projection: s, l")
  }

  test("a parameter is an index, a key or a value") {
    def bound(sql: String, params: SqlParam*): Vector[String] =
      Sql.run(sql, tables, params.toVector, QueryOptions()) match
        case QueryResult.Rows(found) =>
          found.collect().map(_.cells.map(cell).mkString("|")).toVector
        case other => fail(s"unexpected $other")
    bound("select id, l[?], l[?] from t order by id", SqlParam.Int(1), SqlParam.Int(2)) shouldBe
      run("select id, l[1], l[2] from t order by id", file)
    bound("select id from t where m[?] > ? order by id", SqlParam.Text("k1"), SqlParam.Int(9))
      .shouldBe(run("select id from t where m['k1'] > 9 order by id", file))
    bound("select id from t where list_contains(l, ?) order by id", SqlParam.Int(10)) shouldBe
      run("select id from t where list_contains(l, 10) order by id", file)
  }

  private def tables: Map[String, Dataset[Row]] =
    Map("t" -> Dataset.fromSource(ParquetReader.source(file)))

  private def names(sql: String): Vector[String] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(file)))) match
      case QueryResult.Rows(found) =>
        found.collect().headOption.toVector.flatMap(_.fields.map(_.name))
      case other => fail(s"unexpected $other")

  test("a column is named after its field, and * does not show what a query computes") {
    names("select s.a, s.deep.x, l[1], m['k1'], s.a as other from t") shouldBe
      Vector("a", "x", "l[1]", "m['k1']", "other")
    names("select * from t where s.a > 1 and l[1] > 1 order by s.name") shouldBe
      names("select * from t")
    names("select * from t a left join t b on a.s.deep.x = b.id where a.id < 9") shouldBe
      names("select * from t a left join t b on a.k = b.id where a.id < 9")
  }

  test("the same statement on tables of other types is not changed by the first run") {
    val sql = "select t.s.a, t.l[1] from t order by id"
    val first = run(sql, file)
    run(sql, file) shouldBe first
  }

  private def refusal(sql: String): String =
    String.valueOf(intercept[RuntimeException](run(sql, file)).getMessage)

  test("a table wins over a struct column of its name") {
    val path = dir.resolve("names.parquet")
    execute(s"copy (select 1 as a, {'a': 2, 't': 3} as t) to '$path' (format parquet)")
    same(path, "select t.a, t.t.a, t.t.t from t")
  }

  test("a read that has no meaning says why") {
    refusal("select s.none from t") should include("none is not a field of")
    refusal("select k.x from t") should include("k.x")
    refusal("select l['a'] from t") should include("is not supported")
    refusal("select m[1] from t") should include("a key of Int32")
    refusal("select s[1] from t") should include("the name of a field")
    refusal("select l[1:2:0] from t") should include("a slice step of 0")
    refusal("select k[1] from t") should include("index")
    refusal("select other.s.a from t") should include("schema or database name")
    refusal("select len(m) from t") should include("len")
  }
