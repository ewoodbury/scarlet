package externaluser

import java.lang.invoke.MethodHandles
import java.time.LocalDate

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import userfunctions.UserFunctionFixtures

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{Cell, Row, ScarletException, ScarletUserException}
import com.ewoodbury.scarlet.javaapi.Table
import com.ewoodbury.scarlet.javaapi.sql.{SqlFunction, TableFunctions}
import com.ewoodbury.scarlet.sql.*

final class TestDatasetFunctionColumns1206 extends AnyFunSuite with Matchers:

  private def function(owner: Class[?], name: String): SqlFunction =
    SqlFunction.of(MethodHandles.lookup(), owner, name)

  private def table: Dataset[Row] =
    Dataset.fromColumns(
      Vector(
        Column.utf8("customer", Array("a", "b", "a")),
        Column.float64("amount", Array(100.0, 200.0, 0.0)),
        Column.int32("count", Array(1, 2, 3)),
      ),
    )

  test("withFunctionColumn appends a vectorized column and explain names the function") {
    val risk = function(classOf[UserFunctionFixtures], "risk")
    val scored = table.withFunctionColumn("score", risk, "amount", "customer")
    scored.explain() should include("score")
    val rows = scored.collect().toVector
    rows.map(_.cells.lastOption) shouldBe Vector(
      Some(Cell.Float64(1.0)),
      Some(Cell.Float64(2.0)),
      Some(Cell.Float64(0.0)),
    )
    rows.headOption.getOrElse(fail("expected rows")).cells.take(3) shouldBe Vector(
      Cell.Utf8("a"),
      Cell.Float64(100.0),
      Cell.Int32(1),
    )
  }

  test("filterFunction keeps true rows and drops false and null results") {
    val positive = function(classOf[UserFunctionFixtures], "positive")
    val kept = table.filterFunction(positive, "amount")
    kept.collect().map(_.cells.headOption).flatMap(identity).toVector shouldBe Vector(
      Cell.Utf8("a"),
      Cell.Utf8("b"),
    )
    val nulls = Dataset
      .fromColumns(Vector(Column.nullableFloat64("x", Array(0.0, 0.0), Array(true, false))))
    val none = nulls.filterFunction(positive, "x")
    none.count() shouldBe 0L
  }

  test("argument conversions, nulls, exceptions, and nested plans match SQL") {
    val half = function(classOf[UserFunctionFixtures], "halfInt")
    val converted = table.withFunctionColumn("half", half, "count").collect().toVector
    converted.map(_.cells.lastOption) shouldBe Vector(
      Some(Cell.Float64(0.5)),
      Some(Cell.Float64(1.0)),
      Some(Cell.Float64(1.5)),
    )
    val failing = function(classOf[UserFunctionFixtures], "failOn")
    val thrown = intercept[Exception] {
      table.withFunctionColumn("bad", failing, "amount").collect()
    }
    thrown.getMessage should include("bad")
    thrown.getCause shouldBe a[IllegalStateException]
    val nullAccepted = function(classOf[UserFunctionFixtures], "nullAccepted").acceptNulls()
    val withNull = Dataset
      .fromColumns(Vector(Column.nullableUtf8("s", Array("x", "y"), Array(true, false))))
      .withFunctionColumn("n", nullAccepted, "s")
      .collect()
      .map(_.cells.lastOption)
      .toVector
    withNull shouldBe Vector(Some(Cell.Float64(1.0)), Some(Cell.Float64(42.0)))
    val zeroArg = function(classOf[UserFunctionFixtures], "constant")
    val filled = Dataset
      .fromColumns(Vector(Column.int32("i", Array(1, 2))))
      .withFunctionColumn("c", zeroArg)
      .collect()
      .map(_.cells.lastOption)
      .toVector
    filled shouldBe Vector(Some(Cell.Float64(7.0)), Some(Cell.Float64(7.0)))
    val twice = function(classOf[UserFunctionFixtures], "twice")
    val doubled = table
      .withFunctionColumn("d", function(classOf[UserFunctionFixtures], "halfInt"), "count")
      .withFunctionColumn("t", twice, "count")
      .collect()
      .map(_.cells.takeRight(2))
      .toVector
    doubled.headOption shouldBe Some(Vector(Cell.Float64(0.5), Cell.Int64(2L)))
  }

  test("table function errors are refused before running") {
    val half = function(classOf[UserFunctionFixtures], "halfInt")
    val duplicate = intercept[IllegalArgumentException](
      table.withFunctionColumn("amount", half, "count"),
    )
    duplicate.getMessage should include("column amount already exists")
    val missing = intercept[IllegalArgumentException](
      table.withFunctionColumn("x", half, "missing"),
    )
    missing.getMessage should include("column missing does not exist")
    val arity = intercept[IllegalArgumentException](
      table.withFunctionColumn("x", half, "count", "amount"),
    )
    arity.getMessage should include("function x expects 1 arguments, found 2")
    val countLike = function(classOf[UserFunctionFixtures], "risk")
    val filterKind = intercept[IllegalArgumentException](
      table.filterFunction(countLike, "amount", "customer"),
    )
    filterKind.getMessage should include("filter function filter must return boolean")
    val wrongKind = function(classOf[UserFunctionFixtures], "halfInt")
    val kind = intercept[IllegalArgumentException](
      table.withFunctionColumn("x", wrongKind, "customer"),
    )
    kind.getMessage should include("argument 1 is Utf8; expected int")
  }

  test("Java TableFunctions applies the same column functions") {
    val t = Table
      .builder()
      .utf8("customer", Array("a", "b"))
      .float64("amount", Array(100.0, 200.0))
      .build()
    val risk = function(classOf[UserFunctionFixtures], "risk")
    val scored = TableFunctions.withColumn(t, "score", risk, "amount", "customer")
    val engine = com.ewoodbury.scarlet.javaapi.ScarletEngine.create()
    try
      val rows = engine.collect(scored)
      rows.length shouldBe 2
      rows(0).values()(2) shouldBe java.lang.Double.valueOf(1.0)
      rows(1).values()(2) shouldBe java.lang.Double.valueOf(2.0)
      val positive = function(classOf[UserFunctionFixtures], "positive")
      val filtered = TableFunctions.filter(scored, positive, "score")
      engine.collect(filtered).length shouldBe 2
      val none = TableFunctions.withColumn(scored, "ok", positive, "amount")
      engine
        .collect(
          TableFunctions.filter(none, function(classOf[UserFunctionFixtures], "positive"), "score"),
        )
        .length shouldBe 2
    finally engine.close()
  }

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullTable: Table = null

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullFunction: SqlFunction = null

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullName: String = null

  test("null arguments to Dataset and Java TableFunctions fail with ScarletUserException") {
    val half = function(classOf[UserFunctionFixtures], "halfInt")
    val positive = function(classOf[UserFunctionFixtures], "positive")
    val t = Table.builder().int32("count", Array(1, 2)).float64("amount", Array(1.0, 2.0)).build()

    intercept[IllegalArgumentException](table.withFunctionColumn(nullName, half, "count")) shouldBe
      a[ScarletUserException]
    intercept[IllegalArgumentException](
      table.withFunctionColumn("x", nullFunction, "count"),
    ) shouldBe
      a[ScarletUserException]
    intercept[IllegalArgumentException](table.withFunctionColumn("x", half, nullName)) shouldBe
      a[ScarletUserException]
    intercept[IllegalArgumentException](table.filterFunction(nullFunction, "amount")) shouldBe
      a[ScarletUserException]
    intercept[IllegalArgumentException](table.filterFunction(positive, nullName)) shouldBe
      a[ScarletUserException]

    intercept[IllegalArgumentException](
      TableFunctions.withColumn(nullTable, "x", half, "count"),
    ) shouldBe
      a[ScarletUserException]
    intercept[IllegalArgumentException](
      TableFunctions.withColumn(t, "x", nullFunction, "count"),
    ) shouldBe
      a[ScarletUserException]
    intercept[IllegalArgumentException](TableFunctions.withColumn(t, "x", half, nullName)) shouldBe
      a[ScarletUserException]
    intercept[IllegalArgumentException](
      TableFunctions.filter(nullTable, positive, "amount"),
    ) shouldBe
      a[ScarletUserException]
    intercept[IllegalArgumentException](TableFunctions.filter(t, nullFunction, "amount")) shouldBe
      a[ScarletUserException]
  }

  def failOnBool(value: Double): Boolean =
    if value == 0.0 then throw new IllegalStateException("zero-filter")
    else value > 0.0

  test("object nulls skip by default on compiled and fallback paths and invoke with acceptNulls") {
    val strictCompiled = function(classOf[UserFunctionFixtures], "nullAccepted")
    val compiledResult = Dataset
      .fromColumns(Vector(Column.nullableUtf8("s", Array("x", "y"), Array(true, false))))
      .withFunctionColumn("n", strictCompiled, "s")
      .collect()
      .map(_.cells.lastOption)
      .toVector
    compiledResult shouldBe Vector(Some(Cell.Float64(1.0)), Some(Cell.Null))

    val strictFallback = function(classOf[UserFunctionFixtures], "strictNextDate")
    val fallbackResult = Dataset
      .fromColumns(Vector(Column.nullableDate("d", Array(10, 20), Array(true, false))))
      .withFunctionColumn("next_d", strictFallback, "d")
      .collect()
      .map(_.cells.lastOption)
      .toVector
    fallbackResult shouldBe Vector(Some(Cell.Date(11)), Some(Cell.Null))

    val acceptFallback = function(classOf[UserFunctionFixtures], "nullableNextDate").acceptNulls()
    val acceptResult = Dataset
      .fromColumns(Vector(Column.nullableDate("d", Array(10, 20), Array(true, false))))
      .withFunctionColumn("next_d", acceptFallback, "d")
      .collect()
      .map(_.cells.lastOption)
      .toVector
    acceptResult shouldBe Vector(
      Some(Cell.Date(11)),
      Some(Cell.Date(LocalDate.ofEpochDay(0).toEpochDay.toInt)),
    )
  }

  test("user function failures wrap in ScarletException across Scala and Java APIs") {
    val failing = function(classOf[UserFunctionFixtures], "failOn")
    val colThrown = intercept[IllegalArgumentException] {
      table.withFunctionColumn("bad", failing, "amount").collect()
    }
    colThrown shouldBe a[ScarletException]
    colThrown shouldBe a[ScarletUserException]
    colThrown.getMessage should include("bad")
    colThrown.getCause shouldBe a[IllegalStateException]

    val throwingFilter = SqlFunction.of(
      MethodHandles
        .lookup()
        .findVirtual(
          getClass,
          "failOnBool",
          java.lang.invoke.MethodType.methodType(java.lang.Boolean.TYPE, java.lang.Double.TYPE),
        )
        .bindTo(this),
    )
    val filterThrown = intercept[IllegalArgumentException] {
      table.filterFunction(throwingFilter, "amount").collect()
    }
    filterThrown shouldBe a[ScarletException]
    filterThrown shouldBe a[ScarletUserException]
    filterThrown.getMessage should include("filter")
    filterThrown.getCause shouldBe a[IllegalStateException]

    val t = Table.builder().float64("amount", Array(10.0, 0.0)).build()
    val engine = com.ewoodbury.scarlet.javaapi.ScarletEngine.create()
    try
      val javaThrown = intercept[IllegalArgumentException] {
        engine.collect(TableFunctions.withColumn(t, "bad_java", failing, "amount"))
      }
      javaThrown shouldBe a[ScarletException]
      javaThrown shouldBe a[ScarletUserException]
      javaThrown.getMessage should include("bad_java")
      javaThrown.getCause shouldBe a[IllegalStateException]
    finally engine.close()
  }
