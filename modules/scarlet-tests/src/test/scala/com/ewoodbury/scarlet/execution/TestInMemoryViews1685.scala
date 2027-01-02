package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.ScarletEngine
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.sql.*

/**
 * Session views in the engine catalog, following DuckDB 2.0.1: stored definitions, late binding,
 * own scope, aliases, replacement, drops, cycles and refusals.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.SeqApply",
    "org.wartremover.warts.Recursion",
  ),
)
class TestInMemoryViews1685 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private def rows(result: QueryResult): Vector[Seq[Cell]] = result match
    case QueryResult.Rows(found) => found.collect().toVector.map(_.cells)
    case QueryResult.Value(value, _) =>
      Vector(Vector(value.map(Cell.Int64.apply).getOrElse(Cell.Null)))

  private def cells(result: QueryResult): Vector[String] =
    rows(result).map(_.map {
      case Cell.Null => "NULL"
      case Cell.Int32(value) => value.toString
      case Cell.Int64(value) => value.toString
      case Cell.Utf8(value) => value
      case Cell.Bool(value) => value.toString
      case Cell.Decimal(_, _, value) => value.toString
      case _ => "?"
    }.mkString("|"))

  "a view" should "create, query, replace and drop" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table t (a integer, b varchar)", Map.empty)
      val _ = engine.sql("insert into t values (1, 'x'), (2, 'y')", Map.empty)
      val _ = engine.sql("create view v as select a, b from t where a < 2", Map.empty)
      cells(engine.sql("select * from v", Map.empty)) shouldBe Vector("1|x")
      val exists = intercept[ScarletUserFailure] {
        engine.sql("create view v as select 2", Map.empty)
      }
      exists.getMessage should include("view")
      exists.getMessage should include("already exists")
      val _ = engine.sql("drop view v", Map.empty)
      val gone = intercept[ScarletUserFailure] {
        engine.sql("select * from v", Map.empty)
      }
      gone.getMessage should include("v")
      val _ = engine.sql("create view v as select 1 as a", Map.empty)
      cells(engine.sql("select * from v", Map.empty)) shouldBe Vector("1")
      val _ = engine.sql("create or replace view v as select 2 as a", Map.empty)
      cells(engine.sql("select * from v", Map.empty)) shouldBe Vector("2")
      val failedReplace = intercept[ScarletUserFailure] {
        engine.sql("create or replace view v as select * from nope", Map.empty)
      }
      failedReplace.getMessage should include("nope")
      cells(engine.sql("select * from v", Map.empty)) shouldBe Vector("2")
      val _ = engine.sql("drop view v cascade", Map.empty)
      val _ = engine.sql("drop view if exists v", Map.empty)
      val missing = intercept[ScarletUserFailure] {
        engine.sql("create view v as select * from nope", Map.empty)
      }
      missing.getMessage should include("nope")
      val missingIf = intercept[ScarletUserFailure] {
        engine.sql("create view if not exists v as select * from nope", Map.empty)
      }
      missingIf.getMessage should include("nope")
    finally engine.close()
  }

  it should "rename and pad a column list like DuckDB" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table t (i integer)", Map.empty)
      val _ = engine.sql("insert into t values (41), (42)", Map.empty)
      val bad = intercept[ScarletUserFailure] {
        engine.sql("""create view v1 (j, "j2", extra) as select i from t""", Map.empty)
      }
      bad.getMessage.toLowerCase(java.util.Locale.ROOT) should include("alias")
      val _ =
        engine.sql("""create view v1 (j, "j2") as select i, i + 1, i + 2 from t""", Map.empty)
      cells(engine.sql("select j, j2 from v1 order by j", Map.empty)) shouldBe
        Vector("41|42", "42|43")
      // A shorter list leaves the later column under its own name.
      val _ = engine.sql("create view v2 (j) as select i, i + 1 as k from t", Map.empty)
      cells(engine.sql("select j, k from v2 order by j", Map.empty)) shouldBe
        Vector("41|42", "42|43")
      val _ = engine.sql("create view dup (a, a) as select i, i + 1 from t", Map.empty)
      cells(engine.sql("select a, a_1 from dup order by a", Map.empty)) shouldBe
        Vector("41|42", "42|43")
      val _ = engine.sql("create view shorter as select i, i + 1 as k from t", Map.empty)
      val _ = engine.sql("create view renamed (v) as select i + 1 from shorter", Map.empty)
      cells(engine.sql("select v from renamed order by v", Map.empty)) shouldBe
        Vector("42", "43")
    finally engine.close()
  }

  it should "read current rows and a late-bound star" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table t (i integer)", Map.empty)
      val _ = engine.sql("insert into t values (1)", Map.empty)
      val _ = engine.sql("create view v as select * from t", Map.empty)
      val _ = engine.sql("insert into t values (2)", Map.empty)
      cells(engine.sql("select * from v order by i", Map.empty)) shouldBe Vector("1", "2")
      val _ = engine.sql("drop table t", Map.empty)
      val gone = intercept[ScarletUserFailure] {
        engine.sql("select * from v", Map.empty)
      }
      gone.getMessage should include("t")
      val _ = engine.sql("create table t (i integer, j integer)", Map.empty)
      val _ = engine.sql("insert into t values (3, 4)", Map.empty)
      cells(engine.sql("select * from v", Map.empty)) shouldBe Vector("3|4")
      val _ = engine.sql("drop table t", Map.empty)
      val _ = engine.sql("create table t (k integer)", Map.empty)
      val _ = engine.sql("insert into t values (5)", Map.empty)
      cells(engine.sql("select * from v", Map.empty)) shouldBe Vector("5")
    finally engine.close()
  }

  it should "stack views and run them in joins and subqueries" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table t (i integer)", Map.empty)
      val _ = engine.sql("insert into t values (41), (42), (43), (44)", Map.empty)
      val _ = engine.sql(
        "create view v1 (v1c1, v1c2) as select i, i + 1 from t where i > 41",
        Map.empty,
      )
      val _ = engine.sql(
        "create view v2 (v2c1, v2c2, v2c3) as select v1c1, v1c2, v1c1 + v1c2 from v1 where v1c2 > 42",
        Map.empty,
      )
      val _ = engine.sql(
        "create view v3 (v3c1, v3c2) as select v2c1, v2c3 from v2 where v2c1 > 43",
        Map.empty,
      )
      cells(engine.sql("select v3c2 + 1 from v3 where v3c1 > 42", Map.empty)) shouldBe Vector("90")
      cells(engine.sql("select x from v1 t1(x) where x > 42 order by x", Map.empty)) shouldBe
        Vector("43", "44")
      val _ = engine.sql("create view w as select v1c1 from v1", Map.empty)
      cells(engine.sql("select count(*) from w", Map.empty)) shouldBe Vector("3")
      val _ = engine.sql("create or replace view v1 as select 100 as v1c1, 101 as v1c2", Map.empty)
      cells(engine.sql("select v1c1 from w", Map.empty)) shouldBe Vector("100")
      cells(engine.sql("select count(*) from v3", Map.empty)) shouldBe Vector("1")
    finally engine.close()
  }

  it should "run scalar views, CTE views and union views" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create view s as select 'whatever' as x", Map.empty)
      cells(engine.sql("select * from s", Map.empty)) shouldBe Vector("whatever")
      val _ = engine.sql("create view n as select 42", Map.empty)
      cells(engine.sql("select * from n", Map.empty)) shouldBe Vector("42")
      val _ = engine.sql("create table t (i integer)", Map.empty)
      val _ = engine.sql("insert into t values (1)", Map.empty)
      val _ = engine.sql(
        "create view c as with inside as (select i + 1 as i from t) select * from inside",
        Map.empty,
      )
      cells(engine.sql("select * from c", Map.empty)) shouldBe Vector("2")
      val _ = engine.sql("create view u as select 1 as x union all select 2 as x", Map.empty)
      cells(engine.sql("select x from u order by x", Map.empty)) shouldBe Vector("1", "2")
      val _ = engine.sql("create view none as select 1 as x where false", Map.empty)
      cells(engine.sql("select * from none", Map.empty)).isEmpty shouldBe true
      val star = intercept[ScarletUnsupportedFailure] {
        engine.sql("create view bad as select *", Map.empty)
      }
      star.getMessage.toLowerCase(java.util.Locale.ROOT) should include("from")
      val _ = engine.sql("create table nums (v integer)", Map.empty)
      val _ = engine.sql("insert into nums values (1), (2), (3)", Map.empty)
      val _ = engine.sql("create view agg as select count(*) as n, sum(v) as s from nums", Map.empty)
      cells(engine.sql("select n, s from agg", Map.empty)) shouldBe Vector("3|6")
      val _ = engine.sql("create view one as select count(*) from nums", Map.empty)
      cells(engine.sql("select * from one", Map.empty)) shouldBe Vector("3")
    finally engine.close()
  }

  it should "bind a view body in its own scope" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table t (x integer)", Map.empty)
      val _ = engine.sql("insert into t values (5)", Map.empty)
      val _ = engine.sql("create view v as select * from t", Map.empty)
      val _ = engine.sql("create table u (x integer)", Map.empty)
      val _ = engine.sql("insert into u values (9)", Map.empty)
      cells(engine.sql("with t as (select x from u) select * from v", Map.empty)) shouldBe
        Vector("5")
      val _ = engine.sql(
        "create view w as with c as (select 1 as a) select * from c",
        Map.empty,
      )
      val _ = engine.sql("create table u2 (a integer)", Map.empty)
      val _ = engine.sql("insert into u2 values (2)", Map.empty)
      cells(
        engine.sql("with c as (select a from u2) select * from w", Map.empty),
      ) shouldBe Vector("1")
    finally engine.close()
  }

  it should "make repeated output names unique" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table a (column_a integer)", Map.empty)
      val _ = engine.sql("insert into a values (42)", Map.empty)
      val _ = engine.sql("create table b (column_a integer)", Map.empty)
      val _ = engine.sql("insert into b values (37)", Map.empty)
      val _ = engine.sql(
        "create view d as select a.column_a, b.column_a from a cross join b",
        Map.empty,
      )
      cells(engine.sql("select * from d", Map.empty)) shouldBe Vector("42|37")
      cells(engine.sql("select column_a_1 from d", Map.empty)) shouldBe Vector("37")
    finally engine.close()
  }

  it should "invalidate a prepared query when a view is replaced or dropped" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table t (a integer)", Map.empty)
      val _ = engine.sql("insert into t values (1)", Map.empty)
      val _ = engine.sql("create view v as select a from t", Map.empty)
      val prepared = engine.prepare("select a from v order by a")
      cells(prepared.run(Map.empty)) shouldBe Vector("1")
      val _ = engine.sql("create or replace view v as select a + 10 as a from t", Map.empty)
      cells(prepared.run(Map.empty)) shouldBe Vector("11")
      val _ = engine.sql("create table t2 (a integer)", Map.empty)
      val _ = engine.sql("insert into t2 values (7)", Map.empty)
      val _ = engine.sql("insert into t values (2)", Map.empty)
      cells(prepared.run(Map.empty)) shouldBe Vector("11", "12")
      val _ = engine.sql("create or replace view v as select a from t2", Map.empty)
      cells(prepared.run(Map.empty)) shouldBe Vector("7")
      val _ = engine.sql("drop view v", Map.empty)
      intercept[ScarletUserFailure] {
        prepared.run(Map.empty)
      }
    finally engine.close()
  }

  it should "detect direct and indirect cycles" in {
    val engine = ScarletEngine.create()
    try
      val missing = intercept[ScarletUserFailure] {
        engine.sql("create view v as select * from v", Map.empty)
      }
      missing.getMessage should include("v")
      val _ = engine.sql("create table t (a integer)", Map.empty)
      val _ = engine.sql("create view v as select a from t", Map.empty)
      val _ = engine.sql("create or replace view v as select a + 1 as a from v", Map.empty)
      val direct = intercept[ScarletUserFailure] {
        engine.sql("select * from v", Map.empty)
      }
      direct.getMessage should include("recursion")
      val _ = engine.sql("create view leftv as select 1 as a", Map.empty)
      val _ = engine.sql("create view rightv as select * from leftv", Map.empty)
      val _ = engine.sql("create or replace view leftv as select * from rightv", Map.empty)
      val indirect = intercept[ScarletUserFailure] {
        engine.sql("select * from leftv", Map.empty)
      }
      indirect.getMessage should include("recursion")
    finally engine.close()
  }

  it should "share one namespace with tables and keep temporary views separate" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table t (a integer)", Map.empty)
      val _ = engine.sql("create view v as select 1 as a", Map.empty)
      intercept[ScarletUserFailure] {
        engine.sql("create table v (a integer)", Map.empty)
      }
      intercept[ScarletUserFailure] {
        engine.sql("create view t as select 1 as a", Map.empty)
      }
      intercept[ScarletUserFailure] {
        engine.sql("create or replace table v as select a from t", Map.empty)
      }
      intercept[ScarletUserFailure] {
        engine.sql("create or replace view t as select a from t", Map.empty)
      }
      intercept[ScarletUserFailure] {
        engine.sql("drop table v", Map.empty)
      }
      intercept[ScarletUserFailure] {
        engine.sql("drop view t", Map.empty)
      }
      // IF NOT EXISTS is a no-op when any relation of that name exists.
      val _ = engine.sql("create view if not exists t as select 1 as a", Map.empty)
      val _ = engine.sql("create table if not exists v (a integer)", Map.empty)
      cells(engine.sql("select * from t", Map.empty)).isEmpty shouldBe true
      cells(engine.sql("select * from v", Map.empty)) shouldBe Vector("1")
      val _ = engine.sql("create view if not exists v as select * from nope", Map.empty)
      cells(engine.sql("select * from v", Map.empty)) shouldBe Vector("1")
      // Temporary views shadow main views and can be dropped to reveal them.
      val _ = engine.sql("create temp view v as select 2 as a", Map.empty)
      cells(engine.sql("select * from v", Map.empty)) shouldBe Vector("2")
      val _ = engine.sql("drop view temp.v", Map.empty)
      cells(engine.sql("select * from v", Map.empty)) shouldBe Vector("1")
      // A view body sees a temporary table under its name.
      val _ = engine.sql("create temp table tt (a integer)", Map.empty)
      val _ = engine.sql("insert into tt values (8)", Map.empty)
      val _ = engine.sql("create view tv as select * from tt", Map.empty)
      cells(engine.sql("select * from tv", Map.empty)) shouldBe Vector("8")
      val _ = engine.sql("drop table tt", Map.empty)
      intercept[ScarletUserFailure] {
        engine.sql("select * from tv", Map.empty)
      }
      // A temporary view shadows a main table; its body naming the same table is a cycle.
      val _ = engine.sql("create temp view t as select * from t", Map.empty)
      val cycle = intercept[ScarletUserFailure] {
        engine.sql("select * from t", Map.empty)
      }
      cycle.getMessage should include("recursion")
      val _ = engine.sql("drop view temp.t restrict", Map.empty)
      cells(engine.sql("select * from t", Map.empty)).isEmpty shouldBe true
      intercept[ScarletUserFailure] {
        engine.sql("drop view if exists t", Map.empty)
      }
    finally engine.close()
  }

  it should "refuse view targets for DML and unsupported view forms" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table t (a integer)", Map.empty)
      val _ = engine.sql("create view v as select a from t", Map.empty)
      val insert = intercept[ScarletUserFailure] {
        engine.sql("insert into v values (1)", Map.empty)
      }
      insert.getMessage.toLowerCase(java.util.Locale.ROOT) should include("view")
      val update = intercept[ScarletUserFailure] {
        engine.sql("update v set a = 1", Map.empty)
      }
      update.getMessage.toLowerCase(java.util.Locale.ROOT) should include("view")
      val delete = intercept[ScarletUserFailure] {
        engine.sql("delete from v", Map.empty)
      }
      delete.getMessage.toLowerCase(java.util.Locale.ROOT) should include("view")
      Vector(
        "create materialized view mv as select 1 as a",
        "create secure view sv as select 1 as a",
        "create recursive view rv as select 1 as a",
        "create view w with (defer_binding) as select * from t",
        "drop materialized view v",
      ).foreach { sql =>
        val refused = intercept[ScarletUnsupportedFailure] {
          engine.sql(sql, Map.empty)
        }
        refused.getMessage.toLowerCase(java.util.Locale.ROOT) should include("view")
      }
      val stateless = intercept[ScarletUserFailure] {
        Sql.run("create view v as select 1", Map.empty)
      }
      stateless.getMessage should include("engine")
    finally engine.close()
  }

  it should "answer the same on the row path" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table t (i integer)", Map.empty)
      val _ = engine.sql("insert into t values (1), (2), (3)", Map.empty)
      val _ = engine.sql("create view v (x) as select i * 2 from t where i > 1", Map.empty)
      EngineConfig.withOverride(EngineConfig.get.copy(columnarExecution = false)) {
        cells(engine.sql("select x from v order by x", Map.empty)) shouldBe Vector("4", "6")
      }
      cells(engine.sql("select x from v order by x", Map.empty)) shouldBe Vector("4", "6")
    finally engine.close()
  }
