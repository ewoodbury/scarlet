package com.ewoodbury.scarlet.execution

import java.lang.invoke.MethodHandles
import java.util.concurrent.{ExecutorService, Executors}

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import userfunctions.UserFunctionFixtures

import com.ewoodbury.scarlet.api.{Column, Dataset, ScarletEngine}
import com.ewoodbury.scarlet.core.{Cell, ScarletUserException}
import com.ewoodbury.scarlet.javaapi.sql.{SqlFunction, SqlFunctions}
import com.ewoodbury.scarlet.sql.*

final class TestScalaEngineFunctions1206 extends AnyFunSuite with Matchers:

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullExecutor: ExecutorService = null

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullFunctions: SqlFunctions = null

  test(
    "ScarletEngine.create and create(executor) run SQL and withFunctions binds Java functions",
  ) {
    val functions = SqlFunctions
      .builder()
      .add("risk", SqlFunction.of(MethodHandles.lookup(), classOf[UserFunctionFixtures], "risk"))
      .build()
    val rows = Dataset.fromColumns(
      Vector(
        Column.utf8("customer", Array("a", "b")),
        Column.float64("amount", Array(100.0, 200.0)),
      ),
    )
    val engine = ScarletEngine.create().withFunctions(functions)
    try
      engine.sql(
        "select customer, risk(amount, customer) as score from t order by customer",
        Map("t" -> rows),
      ) match
        case QueryResult.Rows(found) =>
          found.collect().map(_.cells.lastOption).toSeq shouldBe Seq(
            Some(Cell.Float64(1.0)),
            Some(Cell.Float64(2.0)),
          )
        case other => fail(s"expected rows, got $other")
      engine.explain("select risk(amount, customer) as score from t", Map("t" -> rows)) should
        include("risk")
      val prepared = engine.prepare("select risk(amount, customer) as score from t")
      prepared.run(Map("t" -> rows)) match
        case QueryResult.Rows(found) => found.count() shouldBe 2L
        case other => fail(s"expected rows, got $other")
    finally engine.close()
    val executor = Executors.newFixedThreadPool(2)
    val plain = ScarletEngine.create(executor)
    try plain.count(Dataset.from(Seq(1, 2, 3))) shouldBe 3L
    finally
      plain.close()
      executor.shutdownNow()
  }

  test("ScarletEngine.create(null) and withFunctions(null) fail with ScarletUserException") {
    val badExecutor = intercept[IllegalArgumentException] {
      val _ = ScarletEngine.create(nullExecutor)
    }
    badExecutor shouldBe a[ScarletUserException]
    val engine = ScarletEngine.create()
    try
      val badFunctions = intercept[IllegalArgumentException] {
        val _ = engine.withFunctions(nullFunctions)
      }
      badFunctions shouldBe a[ScarletUserException]
    finally engine.close()
  }

  test("distinct engines isolate attached functions and prepared query plans") {
    val first = SqlFunctions
      .builder()
      .add("f", SqlFunction.of(MethodHandles.lookup(), classOf[UserFunctionFixtures], "twice"))
      .build()
    val second = SqlFunctions
      .builder()
      .add("f", SqlFunction.of(MethodHandles.lookup(), classOf[UserFunctionFixtures], "halfInt"))
      .build()
    val rows = Dataset.fromColumns(Vector(Column.int32("n", Array(4))))
    val e1 = ScarletEngine.create().withFunctions(first)
    val e2 = ScarletEngine.create().withFunctions(second)
    try
      val p1 = e1.prepare("select f(n) as v from t")
      val p2 = e2.prepare("select f(n) as v from t")
      p1.run(Map("t" -> rows)) match
        case QueryResult.Rows(found) =>
          found.collect().map(_.cells.headOption).toSeq shouldBe Seq(Some(Cell.Int64(8L)))
        case other => fail(s"expected rows, got $other")
      p2.run(Map("t" -> rows)) match
        case QueryResult.Rows(found) =>
          found.collect().map(_.cells.headOption).toSeq shouldBe Seq(Some(Cell.Float64(2.0)))
        case other => fail(s"expected rows, got $other")
    finally
      e1.close()
      e2.close()
  }
