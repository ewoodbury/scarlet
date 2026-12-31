package com.ewoodbury.scarlet.execution

import java.lang.invoke.MethodHandles

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import userfunctions.UserFunctionFixtures

import com.ewoodbury.scarlet.javaapi.Table
import com.ewoodbury.scarlet.javaapi.sql.{Engine, SqlFunction, SqlFunctions}

final class TestSqlUserFunctions1206 extends AnyFlatSpec with Matchers:

  private def function(owner: Class[?], name: String): SqlFunction =
    SqlFunction.of(MethodHandles.lookup(), owner, name)

  private def tables: java.util.Map[String, Table] =
    val table = Table
      .builder()
      .utf8("customer", Array("a", "b", "a", "c"))
      .float64("amount", Array(100.0, 200.0, 0.0, 50.0))
      .int64("units", Array(1L, 2L, 3L, 4L))
      .int32("count", Array(1, 2, 3, 4))
      .build()
    val map = new java.util.HashMap[String, Table]()
    map.put("payments", table)
    map

  "a Java scalar function in SQL" should "bind and run in projection and WHERE" in {
    val functions = SqlFunctions
      .builder()
      .add("risk", function(classOf[UserFunctionFixtures], "risk"))
      .build()
    val engine = Engine.create(functions)
    try
      val result = engine.sql(
        "select customer, risk(amount, customer) as score from payments where risk(amount, customer) > 1.0 order by customer",
        tables,
      )
      val rows = result.rows()
      rows.length shouldBe 1
      rows(0).values()(0) shouldBe "b"
      rows(0).values()(1) shouldBe java.lang.Double.valueOf(2.0)
    finally engine.close()
  }

  "a Java function" should "accept int for long and double parameters" in {
    val functions = SqlFunctions
      .builder()
      .add("half", function(classOf[UserFunctionFixtures], "halfInt"))
      .add("add", function(classOf[UserFunctionFixtures], "addIntDouble"))
      .add("twice", function(classOf[UserFunctionFixtures], "twice"))
      .build()
    val engine = Engine.create(functions)
    try
      val result = engine.sql(
        "select half(count), add(count, amount), twice(count) from payments order by count",
        tables,
      )
      val rows = result.rows()
      rows.length shouldBe 4
      rows(0).values()(0) shouldBe java.lang.Double.valueOf(0.5)
      rows(0).values()(1) shouldBe java.lang.Double.valueOf(101.0)
      rows(0).values()(2) shouldBe java.lang.Long.valueOf(2L)
    finally engine.close()
  }

  "a null argument" should "give null without a call, and acceptNulls passes object null" in {
    val functions = SqlFunctions
      .builder()
      .add("greet", function(classOf[UserFunctionFixtures], "greeting").acceptNulls())
      .add("nom", function(classOf[UserFunctionFixtures], "alwaysNull"))
      .build()
    val engine = Engine.create(functions)
    try
      val nullTable = Table
        .builder()
        .nullableUtf8("name", Array("x", "y"), Array(true, false))
        .build()
      val map = new java.util.HashMap[String, Table]()
      map.put("people", nullTable)
      val rows = engine.sql("select greet(name), nom(name) from people order by name", map).rows()
      rows.length shouldBe 2
      rows(0).values()(0) shouldBe "hi x"
      Option(rows(0).values()(1)).isEmpty shouldBe true
      rows(1).values()(0) shouldBe "none"
      Option(rows(1).values()(1)).isEmpty shouldBe true
    finally engine.close()
  }

  "CASE" should "not call a function on an unchosen arm" in {
    val functions = SqlFunctions
      .builder()
      .add("divide", function(classOf[UserFunctionFixtures], "failOn"))
      .build()
    val engine = Engine.create(functions)
    try
      val result = engine.sql(
        "select case when amount <> 0 then divide(amount) end from payments order by amount",
        tables,
      )
      val rows = result.rows()
      rows.length shouldBe 4
      Option(rows(0).values()(0)).isEmpty shouldBe true
    finally engine.close()
  }

  "a function exception" should "name the function and keep the cause" in {
    val functions = SqlFunctions
      .builder()
      .add("boom", function(classOf[UserFunctionFixtures], "failOn"))
      .build()
    val engine = Engine.create(functions)
    try
      val failure = intercept[IllegalArgumentException] {
        engine.sql("select boom(amount) from payments", tables).rows()
      }
      failure.getMessage should include("boom")
      failure.getCause shouldBe a[java.lang.IllegalStateException]
    finally engine.close()
  }
