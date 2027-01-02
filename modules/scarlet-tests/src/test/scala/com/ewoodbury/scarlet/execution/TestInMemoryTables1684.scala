package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset, ScarletEngine}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.*

@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"))
class TestInMemoryTables1684 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private def rows(result: QueryResult): Vector[Seq[Cell]] = result match
    case QueryResult.Rows(found) => found.collect().toVector.map(_.cells)
    case QueryResult.Value(value, _) =>
      Vector(Vector(value.map(Cell.Int64.apply).getOrElse(Cell.Null)))

  private def cells(result: QueryResult): Vector[String] =
    rows(result).map(row => row.map {
      case Cell.Null => "NULL"
      case Cell.Int32(value) => value.toString
      case Cell.Int64(value) => value.toString
      case Cell.Utf8(value) => value
      case Cell.Float64(value) => value.toString
      case _ => "?"
    }.mkString("|"))

  "an engine catalog" should "create, insert, query and drop a table" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table t (a integer, b varchar)", Map.empty)
      val inserted = rows(engine.sql("insert into t values (1, 'x'), (2, 'y')", Map.empty))
      inserted shouldBe Vector(Vector(Cell.Int64(2L)))
      cells(engine.sql("select a, b from t order by a", Map.empty)) shouldBe
        Vector("1|x", "2|y")
      val _ = engine.sql("insert into t (b, a) values ('z', 3)", Map.empty)
      cells(engine.sql("select a, b from t order by a", Map.empty)) shouldBe
        Vector("1|x", "2|y", "3|z")
      val dropped = rows(engine.sql("drop table t", Map.empty))
      dropped.isEmpty shouldBe true
      val error = intercept[ScarletUserFailure] {
        engine.sql("select * from t", Map.empty)
      }
      error.getMessage should include("t")
    finally engine.close()
  }

  it should "keep defaults and enforce NOT NULL atomically" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql(
        "create table t (a integer not null, b varchar default 'd', c double default 1.5)",
        Map.empty,
      )
      val _ = engine.sql("insert into t (a) values (4)", Map.empty)
      cells(engine.sql("select a, b, c from t", Map.empty)) shouldBe Vector("4|d|1.5")
      val failed = intercept[ScarletUserFailure] {
        engine.sql("insert into t (b) values ('x')", Map.empty)
      }
      failed.getMessage should include("NOT NULL")
      val failed2 = intercept[ScarletUserFailure] {
        engine.sql("insert into t (a) values (NULL)", Map.empty)
      }
      failed2.getMessage should include("NOT NULL")
      // A failed multi-row insert leaves the table unchanged.
      val failed3 = intercept[ScarletUserFailure] {
        engine.sql("insert into t (a) values (5), (NULL)", Map.empty)
      }
      failed3.getMessage should include("NOT NULL")
      cells(engine.sql("select count(*) from t", Map.empty)) shouldBe Vector("1")
      val bad = intercept[ScarletUserFailure] {
        engine.sql("insert into t values (6)", Map.empty)
      }
      bad.getMessage should include("values")
    finally engine.close()
  }

  it should "create a table from a query and replace it from itself" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table s (a integer, b integer)", Map.empty)
      val _ = engine.sql("insert into s values (1, 2)", Map.empty)
      val made = rows(engine.sql("create table t as select a, b from s", Map.empty))
      made shouldBe Vector(Vector(Cell.Int64(1L)))
      cells(engine.sql("select a, b from t", Map.empty)) shouldBe Vector("1|2")
      val _ = engine.sql("create table u as select a + 1 as a from t", Map.empty)
      cells(engine.sql("select a from u", Map.empty)) shouldBe Vector("2")
      val _ = engine.sql("create or replace table u as select a + 1 as a from u", Map.empty)
      cells(engine.sql("select a from u", Map.empty)) shouldBe Vector("3")
      val failed = intercept[ScarletUserFailure] {
        engine.sql("create table if not exists t as select * from no_such", Map.empty)
      }
      failed.getMessage should include("no_such")
    finally engine.close()
  }

  it should "shadow a main table with a temporary one" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table t (a integer)", Map.empty)
      val _ = engine.sql("insert into t values (1)", Map.empty)
      val _ = engine.sql("create temp table t (a integer)", Map.empty)
      val _ = engine.sql("insert into t values (2)", Map.empty)
      cells(engine.sql("select a from t", Map.empty)) shouldBe Vector("2")
      val _ = engine.sql("drop table temp.t", Map.empty)
      cells(engine.sql("select a from t", Map.empty)) shouldBe Vector("1")
    finally engine.close()
  }

  it should "isolate engines and release the catalog on close" in {
    val first = ScarletEngine.create()
    val second = ScarletEngine.create()
    try
      val _ = first.sql("create table t (a integer)", Map.empty)
      val _ = first.sql("insert into t values (1)", Map.empty)
      val refused = intercept[ScarletUserFailure] {
        second.sql("select * from t", Map.empty)
      }
      refused.getMessage should include("t")
    finally
      first.close()
      second.close()
    val closed = intercept[IllegalStateException] {
      first.sql("select * from t", Map.empty)
    }
    closed.getMessage should include("closed")
  }

  it should "resolve caller tables, collisions and read-only caller tables" in {
    val engine = ScarletEngine.create()
    val caller = Map("u" -> Dataset.fromColumns(Vector(Column.int32("a", Array(1, 2)))))
    try
      val _ = engine.sql("create table t (a integer)", Map.empty)
      val _ = engine.sql("insert into t values (5)", Map.empty)
      // An unused collision does not fail.
      val unused = Map("t2" -> Dataset.fromColumns(Vector(Column.int32("a", Array(9)))))
      cells(engine.sql("select a from t", unused)) shouldBe Vector("5")
      cells(engine.sql("select a from u order by a", caller)) shouldBe Vector("1", "2")
      val collision = Map("t" -> Dataset.fromColumns(Vector(Column.int32("a", Array(7)))))
      val ambiguous = intercept[ScarletUserFailure] {
        engine.sql("select a from t", collision)
      }
      ambiguous.getMessage should include("ambiguous")
      // A CTE shadows the base table.
      cells(
        engine.sql(
          "with t as (select a + 1 as a from u) select a from t order by a",
          collision + ("u" -> caller("u")),
        ),
      ) shouldBe Vector("2", "3")
      val primaries = intercept[ScarletUnsupportedFailure] {
        engine.sql("create table p (a integer primary key)", Map.empty)
      }
      primaries.getMessage.toLowerCase(java.util.Locale.ROOT) should include("primary")
      val insertCaller = intercept[ScarletUserFailure] {
        engine.sql("insert into u values (3)", caller)
      }
      insertCaller.getMessage.toLowerCase(java.util.Locale.ROOT) should include("read-only")
      val dropCaller = intercept[ScarletUserFailure] {
        engine.sql("drop table u", caller)
      }
      dropCaller.getMessage.toLowerCase(java.util.Locale.ROOT) should include("read-only")
    finally engine.close()
  }

  it should "keep a stateless run refusing table statements" in {
    val error = intercept[ScarletUserFailure] {
      Sql.run("create table t (a integer)", Map.empty)
    }
    error.getMessage should include("engine")
  }

  it should "snapshot selects and prepared queries by catalog version" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table t (a integer)", Map.empty)
      val _ = engine.sql("insert into t values (1)", Map.empty)
      val prepared = engine.prepare("select count(*) from t")
      rows(prepared.run(Map.empty)) shouldBe Vector(Vector(Cell.Int64(1L)))
      val snapshot = engine.sql("select a from t order by a", Map.empty)
      val insert = engine.prepare("insert into t values (2)")
      val _ = insert.run(Map.empty)
      val _ = insert.run(Map.empty)
      cells(snapshot) shouldBe Vector("1")
      rows(prepared.run(Map.empty)) shouldBe Vector(Vector(Cell.Int64(3L)))
      cells(engine.prepare("select a from t order by a").run(Map.empty)) shouldBe
        Vector("1", "2", "2")
    finally engine.close()
  }

  it should "insert from a select with casts and self-reference" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table s (txt varchar, n integer)", Map.empty)
      val _ = engine.sql("insert into s values ('5', 2), ('7', 3)", Map.empty)
      val _ = engine.sql("create table t (a integer not null, b integer default 9)", Map.empty)
      val _ = engine.sql(
        "insert into t (a) select cast(txt as integer) from s order by n",
        Map.empty,
      )
      cells(engine.sql("select a, b from t order by a", Map.empty)) shouldBe
        Vector("5|9", "7|9")
      val _ = engine.sql("insert into t select a + 1, a from t where a < 7", Map.empty)
      cells(engine.sql("select a, b from t order by a", Map.empty)) shouldBe
        Vector("5|9", "6|5", "7|9")
      val failed = intercept[ScarletUserFailure] {
        engine.sql("insert into t (a) select 'bad' from s", Map.empty)
      }
      failed.getMessage.toLowerCase(java.util.Locale.ROOT) should include("bad")
      cells(engine.sql("select count(*) from t", Map.empty)) shouldBe Vector("3")
    finally engine.close()
  }

  it should "serialize concurrent inserts without losing rows" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table t (a integer)", Map.empty)
      val threads = (1 to 4).map { worker =>
        val thread = new Thread(() =>
          (0 until 25).foreach { row =>
            val _ = engine.sql(s"insert into t values (${worker * 100 + row})", Map.empty)
          },
        )
        thread.start()
        thread
      }
      threads.foreach(_.join())
      cells(engine.sql("select count(*) from t", Map.empty)) shouldBe Vector("100")
      cells(engine.sql("select min(a) from t", Map.empty)) shouldBe Vector("100")
      cells(engine.sql("select max(a) from t", Map.empty)) shouldBe Vector("424")
    finally engine.close()
  }

  it should "refuse constraints and unsupported statements by name" in {
    val engine = ScarletEngine.create()
    try
      val sized = intercept[ScarletUnsupportedFailure] {
        engine.sql("create table t (a varchar(10))", Map.empty)
      }
      sized.getMessage.toLowerCase(java.util.Locale.ROOT) should include("varchar")
    finally engine.close()
  }
