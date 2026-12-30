package com.ewoodbury.scarlet.execution

import java.lang.invoke.MethodHandles
import java.util.concurrent.Executors

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import userfunctions.UserFunctionFixtures

import com.ewoodbury.scarlet.api.{Column, Dataset, ScarletEngine}
import com.ewoodbury.scarlet.javaapi.sql.{SqlFunction, SqlFunctions}
import com.ewoodbury.scarlet.sql.*

final class TestScalaEngineFunctions1206 extends AnyFunSuite with Matchers:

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
            Some(com.ewoodbury.scarlet.core.Cell.Float64(1.0)),
            Some(com.ewoodbury.scarlet.core.Cell.Float64(2.0)),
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
