package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset, ScarletEngine}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.*

@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"))
class TestSqlInMemorySmall1687 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private def rows(result: QueryResult): Vector[Seq[Cell]] = result match
    case QueryResult.Rows(found) => found.collect().toVector.map(_.cells)
    case QueryResult.Value(value, _) =>
      Vector(Vector(value.map(Cell.Int64.apply).getOrElse(Cell.Null)))

  private def cells(result: QueryResult): Vector[String] =
    rows(result).map(row =>
      row
        .map {
          case Cell.Null => "NULL"
          case Cell.Int32(value) => value.toString
          case Cell.Int64(value) => value.toString
          case Cell.Utf8(value) => value
          case Cell.Bool(value) => value.toString
          case Cell.Float64(value) => value.toString
          case Cell.Decimal(_, scale, value) =>
            new java.math.BigDecimal(java.math.BigInteger.valueOf(value), scale).toPlainString
          case _ => "?"
        }
        .mkString("|"),
    )

  "truncate" should "empty a table, return its row count and keep its schema and defaults" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql(
        "create table t (a integer not null, b varchar default 'd', c double default 1.5)",
        Map.empty,
      )
      val _ =
        engine.sql("insert into t values (1, 'x', 2.5), (2, 'y', 3.5), (3, 'z', 4.5)", Map.empty)
      val before = engine.sql("select a, b, c from t order by a", Map.empty)
      val removed = rows(engine.sql("truncate table t", Map.empty))
      removed shouldBe Vector(Vector(Cell.Int64(3L)))
      // An earlier select still sees the snapshot it was taken from.
      cells(before) shouldBe Vector("1|x|2.5", "2|y|3.5", "3|z|4.5")
      cells(engine.sql("select count(*) from t", Map.empty)) shouldBe Vector("0")
      // Defaults and NOT NULL survive the truncation.
      cells(engine.sql("select a, b, c from t", Map.empty)) shouldBe Vector.empty[String]
      val _ = engine.sql("insert into t (a) values (9)", Map.empty)
      cells(engine.sql("select a, b, c from t", Map.empty)) shouldBe Vector("9|d|1.5")
    finally engine.close()
  }

  it should "accept the plain form and truncate only the named temporary table" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table t (a integer)", Map.empty)
      val _ = engine.sql("insert into t values (1)", Map.empty)
      val _ = engine.sql("create temp table t (a integer)", Map.empty)
      val _ = engine.sql("insert into t values (2)", Map.empty)
      val removed = rows(engine.sql("truncate t", Map.empty))
      removed shouldBe Vector(Vector(Cell.Int64(1L)))
      cells(engine.sql("select a from t", Map.empty)) shouldBe Vector.empty[String]
      val _ = engine.sql("drop table temp.t", Map.empty)
      cells(engine.sql("select a from t", Map.empty)) shouldBe Vector("1")
    finally engine.close()
  }

  it should "refuse missing, caller-supplied and cascade forms by name" in {
    val engine = ScarletEngine.create()
    val caller = Map("u" -> Dataset.fromColumns(Vector(Column.int32("a", Array(1)))))
    try
      val missing = intercept[ScarletUserFailure] {
        engine.sql("truncate table nope", Map.empty)
      }
      missing.getMessage should include("does not exist")
      val readOnly = intercept[ScarletUserFailure] {
        engine.sql("truncate table u", caller)
      }
      readOnly.getMessage.toLowerCase(java.util.Locale.ROOT) should include("read-only")
      val _ = engine.sql("create table t (a integer)", Map.empty)
      val cascade = intercept[ScarletUnsupportedFailure] {
        engine.sql("truncate table t cascade", Map.empty)
      }
      cascade.getMessage.toLowerCase(java.util.Locale.ROOT) should include("cascade")
      cells(engine.sql("select count(*) from t", Map.empty)) shouldBe Vector("0")
    finally engine.close()
  }

  "insert default values" should "insert one row of defaults and NULLs, enforcing NOT NULL" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql(
        "create table t (a integer, b varchar default 'd', c double default 1.5)",
        Map.empty,
      )
      val inserted = rows(engine.sql("insert into t default values", Map.empty))
      inserted shouldBe Vector(Vector(Cell.Int64(1L)))
      cells(engine.sql("select a, b, c from t", Map.empty)) shouldBe Vector("NULL|d|1.5")
      val _ = engine.sql("create table n (a integer not null, b varchar)", Map.empty)
      val rejected = intercept[ScarletUserFailure] {
        engine.sql("insert into n default values", Map.empty)
      }
      rejected.getMessage should include("NOT NULL")
      cells(engine.sql("select count(*) from n", Map.empty)) shouldBe Vector("0")
    finally engine.close()
  }

  "create table as values" should "infer column0 and column1 names and types" in {
    val engine = ScarletEngine.create()
    try
      val made = rows(engine.sql("create table t as values (1, 'x'), (2, 'y')", Map.empty))
      made shouldBe Vector(Vector(Cell.Int64(2L)))
      cells(engine.sql("select column0, column1 from t order by column0", Map.empty)) shouldBe
        Vector("1|x", "2|y")
      val _ = engine.sql("insert into t values (3, 'z')", Map.empty)
      cells(engine.sql("select column0, column1 from t order by column0", Map.empty)) shouldBe
        Vector("1|x", "2|y", "3|z")
    finally engine.close()
  }

  it should "accept a column list, widen mixed numerics and respect if-not-exists" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table t (x, y) as values (1, 2.5), (2, 3.5)", Map.empty)
      cells(engine.sql("select x, y from t order by x", Map.empty)) shouldBe Vector(
        "1|2.5",
        "2|3.5",
      )
      val kept = rows(engine.sql("create table if not exists t as values (9, 9.5)", Map.empty))
      kept.isEmpty shouldBe true
      cells(engine.sql("select count(*) from t", Map.empty)) shouldBe Vector("2")
      val _ = engine.sql("create or replace table t as values (7, 7.5)", Map.empty)
      cells(engine.sql("select column0, column1 from t", Map.empty)) shouldBe Vector("7|7.5")
    finally engine.close()
  }

  it should "keep NULLs and booleans in the inferred columns" in {
    val engine = ScarletEngine.create()
    try
      val _ = engine.sql("create table t as values (1, true, NULL), (2, false, 'z')", Map.empty)
      cells(
        engine.sql("select column0, column1, column2 from t order by column0", Map.empty),
      ) shouldBe
        Vector("1|true|NULL", "2|false|z")
    finally engine.close()
  }
