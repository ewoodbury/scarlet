package com.ewoodbury.scarlet.execution

import java.lang.invoke.{MethodHandles, MethodType}
import java.util.concurrent.{CancellationException, CountDownLatch, TimeUnit}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import userfunctions.UserFunctionFixtures

import com.ewoodbury.scarlet.core.MemoryLimitExceededException
import com.ewoodbury.scarlet.javaapi.sql.{Engine, SqlFunction, SqlFunctions}
import com.ewoodbury.scarlet.javaapi.{QueryOptions, Table}

@SuppressWarnings(Array("org.wartremover.warts.ThreadSleep"))
final class TestSqlUserFunctionApi1206 extends AnyFlatSpec with Matchers with SqlBatch:

  private def fn(name: String): SqlFunction =
    SqlFunction.of(MethodHandles.lookup(), classOf[UserFunctionFixtures], name)

  private def tableMap(name: String, table: Table): java.util.Map[String, Table] =
    val map = new java.util.HashMap[String, Table]()
    map.put(name, table)
    map

  private def payments(): java.util.Map[String, Table] =
    val table = Table
      .builder()
      .int32("id", Array(1, 2, 3, 4))
      .utf8("customer", Array("a", "b", "a", "c"))
      .float64("amount", Array(100.0, 200.0, 0.0, 50.0))
      .int64("units", Array(1L, 2L, 3L, 4L))
      .int32("count", Array(1, 2, 3, 4))
      .build()
    tableMap("payments", table)

  "the builder" should "refuse overloaded methods without a MethodType and accept one with it" in {
    val ambiguous = SqlFunctions.builder().add("over", fn("over"))
    val failure = intercept[IllegalArgumentException] { ambiguous.build() }
    failure.getMessage should include("overloaded")
    val exactType = MethodType.methodType(java.lang.Integer.TYPE, java.lang.Integer.TYPE)
    val exact =
      SqlFunction.of(MethodHandles.lookup(), classOf[UserFunctionFixtures], "over", exactType)
    val engine = Engine.create(SqlFunctions.builder().add("over", exact).build())
    try
      val rows = engine.sql("select over(count) from payments order by count", payments()).rows()
      rows(0).values()(0) shouldBe java.lang.Integer.valueOf(2)
      rows(3).values()(0) shouldBe java.lang.Integer.valueOf(5)
    finally engine.close()
  }

  it should "refuse unsupported types, a missing method, built-ins, duplicates, arity over eight, and option misuse" in {
    def refused(build: => SqlFunctions): String =
      intercept[IllegalArgumentException] { build }.getMessage

    refused(SqlFunctions.builder().add("bad", fn("unsupported")).build()) should include("short")
    refused(SqlFunctions.builder().add("boxed", fn("boxed")).build()) should include("Integer")
    refused(
      SqlFunctions
        .builder()
        .add(
          "missing",
          SqlFunction.of(MethodHandles.lookup(), classOf[UserFunctionFixtures], "absent"),
        )
        .build(),
    ) should include("absent")
    refused(SqlFunctions.builder().add("lower", fn("echoDouble")).build()) should include(
      "built-in",
    )
    refused(
      SqlFunctions
        .builder()
        .add("echoDouble", fn("echoDouble"))
        .add("ECHODOUBLE", fn("echoDouble"))
        .build(),
    ) should include("twice")
    refused(SqlFunctions.builder().add("nine", fn("nine")).build()) should include("9")
    refused(SqlFunctions.builder().add("dec", fn("echoDecimal")).build()) should include(
      "BigDecimal",
    )
    refused(
      SqlFunctions.builder().add("bad", fn("echoDouble").acceptNulls()).build(),
    ) should include("primitive")
    refused(
      SqlFunctions.builder().add("bad", fn("echoDouble").decimalResult(8, 2)).build(),
    ) should include("decimalResult")
    refused(
      SqlFunctions.builder().add("bad", fn("echoDecimal").decimalResult(20, 2)).build(),
    ) should include("decimalResult")
    refused(SqlFunctions.builder().add("", fn("echoDouble")).build()) should include("empty")
  }

  it should "accept a bound instance method through SqlFunction.of(MethodHandle)" in {
    val handle = MethodHandles
      .lookup()
      .findVirtual(
        classOf[UserFunctionFixtures],
        "bound",
        MethodType.methodType(java.lang.Double.TYPE, java.lang.Double.TYPE),
      )
      .bindTo(new UserFunctionFixtures(10.0))
    val functions = SqlFunctions
      .builder()
      .add("bound", SqlFunction.of(handle))
      .add("constant", fn("constant"))
      .build()
    val engine = Engine.create(functions)
    try
      val rows =
        engine.sql("select bound(amount), constant() from payments order by id", payments()).rows()
      rows(0).values()(0) shouldBe java.lang.Double.valueOf(110.0)
      rows(0).values()(1) shouldBe java.lang.Double.valueOf(7.0)
    finally engine.close()
  }

  "argument conversions" should "allow int to long and int to double and refuse the rest with both types" in {
    val functions = SqlFunctions
      .builder()
      .add("twice", fn("twice"))
      .add("echoDouble", fn("echoDouble"))
      .add("echoInt", fn("echoInt"))
      .build()
    val engine = Engine.create(functions)
    try
      val accepted =
        engine.sql("select twice(count) from payments order by count", payments()).rows()
      accepted(0).values()(0) shouldBe java.lang.Long.valueOf(2L)
      val longInt = intercept[IllegalArgumentException] {
        engine.sql("select echoInt(units) from payments", payments()).rows()
      }
      longInt.getMessage should include("Int64")
      longInt.getMessage should include("int")
      val longDouble = intercept[IllegalArgumentException] {
        engine.sql("select echoDouble(units) from payments", payments()).rows()
      }
      longDouble.getMessage should include("Int64")
      longDouble.getMessage should include("double")
    finally engine.close()
  }

  "explain" should "name the user function" in {
    val functions = SqlFunctions.builder().add("risk", fn("risk")).build()
    val engine = Engine.create(functions)
    try
      val text = engine.explain(
        "select customer, risk(amount, customer) as score from payments where risk(amount, customer) > 1.0",
        payments(),
      )
      text should include("risk")
    finally engine.close()
  }

  "CASE" should "call exactly the chosen arm across several WHENs, including a counter" in {
    UserFunctionFixtures.resetCount()
    val functions = SqlFunctions
      .builder()
      .add("countCalls", fn("countCalls").notDeterministic())
      .add("failOn", fn("failOn"))
      .build()
    val engine = Engine.create(functions)
    try
      val rows = engine
        .sql(
          """select case when amount = 0 then countCalls(amount)
          | when amount = 100 then countCalls(amount)
          | else countCalls(amount) end from payments""".stripMargin,
          payments(),
        )
        .rows()
      rows.length shouldBe 4
      UserFunctionFixtures.callCount.get() shouldBe 4
      val chosen = engine
        .sql(
          """select case when amount <> 0 then failOn(amount) else cast(1 as double) end
          | from payments order by id""".stripMargin,
          payments(),
        )
        .rows()
      chosen(2).values()(0) shouldBe java.lang.Double.valueOf(1.0)
    finally engine.close()
  }

  "a not deterministic function" should "run once per row even through a prepared query run twice" in {
    UserFunctionFixtures.resetCount()
    val functions = SqlFunctions
      .builder()
      .add("countCalls", fn("countCalls").notDeterministic())
      .build()
    val engine = Engine.create(functions)
    try
      val prepared = engine.prepare("select countCalls(amount) from payments")
      val options = QueryOptions.builder().build()
      val first = prepared.run(payments(), java.util.Collections.emptyList(), options)
      first.rows().length shouldBe 4
      UserFunctionFixtures.callCount.get() shouldBe 4
      val second = prepared.run(payments(), java.util.Collections.emptyList(), options)
      second.rows().length shouldBe 4
      UserFunctionFixtures.callCount.get() shouldBe 8
    finally engine.close()
  }

  "WHERE with AND" should "run cheap built-in filters before a user function in either order" in {
    val functions = SqlFunctions.builder().add("failOn", fn("failOn")).build()
    val engine = Engine.create(functions)
    try
      val first = engine
        .sql(
          "select id from payments where failOn(amount) > 0.0 and amount <> 0 order by id",
          payments(),
        )
        .rows()
      first.map(_.values()(0)).toSeq shouldBe Seq[Object](
        Integer.valueOf(1),
        Integer.valueOf(2),
        Integer.valueOf(4),
      )
      val second = engine
        .sql(
          "select id from payments where amount <> 0 and failOn(amount) > 0.0 order by id",
          payments(),
        )
        .rows()
      second.map(_.values()(0)).toSeq shouldBe Seq[Object](
        Integer.valueOf(1),
        Integer.valueOf(2),
        Integer.valueOf(4),
      )
    finally engine.close()
  }

  "COALESCE and NULLIF" should "refuse a user function" in {
    val functions = SqlFunctions.builder().add("risk", fn("risk")).build()
    val engine = Engine.create(functions)
    try
      an[IllegalArgumentException] should be thrownBy engine.sql(
        "select coalesce(risk(amount, customer), 0.0) from payments",
        payments(),
      )
      an[IllegalArgumentException] should be thrownBy engine.sql(
        "select nullif(risk(amount, customer), 0.0) from payments",
        payments(),
      )
    finally engine.close()
  }

  "user functions in SQL clauses" should "work in GROUP BY, HAVING, ORDER BY, sum, aggregate results, CTEs and joins" in {
    val functions = SqlFunctions
      .builder()
      .add("risk", fn("risk"))
      .add("echoLong", fn("echoLong"))
      .add("bucket", fn("bucketLong"))
      .add("positive", fn("positive"))
      .add("halfLong", fn("halfLong"))
      .build()
    val engine = Engine.create(functions)
    try
      val grouped = engine
        .sql(
          "select echoLong(units) as u, count(*) as c from payments group by echoLong(units) order by u",
          payments(),
        )
        .rows()
      grouped.length shouldBe 4

      val having = engine
        .sql(
          "select customer, sum(units) as total from payments group by customer having echoLong(sum(units)) > 2 order by customer",
          payments(),
        )
        .rows()
      having.map(_.values()(0)).toSeq shouldBe Seq[Object]("a", "c")

      val ordered = engine
        .sql(
          "select customer, risk(amount, customer) as score from payments order by score desc, customer",
          payments(),
        )
        .rows()
      ordered(0).values()(0) shouldBe "b"

      val summed = engine.sql(
        "select sum(bucket(amount)) from payments",
        payments(),
      )
      summed.isScalar() shouldBe true
      summed.scalarValue() shouldBe 3L

      val overAggregate = engine
        .sql(
          "select halfLong(total) from (select customer, count(*) as total from payments group by customer) d order by customer",
          payments(),
        )
        .rows()
      overAggregate(0).values()(0) shouldBe java.lang.Double.valueOf(1.0)

      val cte = engine
        .sql(
          """with scored as (select id, risk(amount, customer) as score from payments)
          | select a.id, a.score from scored a join scored b on a.id = b.id
          | order by a.id""".stripMargin,
          payments(),
        )
        .rows()
      cte.length shouldBe 4

      val right = Table
        .builder()
        .int32("id", Array(1, 2, 3))
        .int64("target", Array(10L, 20L, 30L))
        .build()
      val joined = engine
        .sql(
          """select payments.id from payments join right on payments.id = right.id
          | and positive(payments.amount) and echoLong(payments.units) > 1
          | order by payments.id""".stripMargin, {
            val map = payments()
            map.put("right", right)
            map
          },
        )
        .rows()
      joined.map(_.values()(0)).toSeq shouldBe Seq[Object](Integer.valueOf(2))

      val prepared = engine.prepare(
        "select customer, risk(amount, ?) from payments where amount > ? order by id",
      )
      val params = java.util.Arrays.asList[Object]("US", java.lang.Double.valueOf(60.0))
      val preparedRows = prepared.run(payments(), params, QueryOptions.builder().build()).rows()
      preparedRows.length shouldBe 2
      preparedRows(0).values()(1) shouldBe java.lang.Double.valueOf(1.05)
      preparedRows(1).values()(1) shouldBe java.lang.Double.valueOf(2.05)
    finally engine.close()
  }

  "a function exception" should "name the function and keep the cause, and an Error must propagate" in {
    val functions = SqlFunctions
      .builder()
      .add("failOn", fn("failOn"))
      .add("throwError", fn("throwError"))
      .build()
    val engine = Engine.create(functions)
    try
      val failure = intercept[IllegalArgumentException] {
        engine.sql("select failOn(amount) from payments", payments()).rows()
      }
      failure.getMessage should include("failOn")
      failure.getCause shouldBe a[java.lang.IllegalStateException]
      val error = intercept[OutOfMemoryError] {
        engine.sql("select throwError(amount) from payments", payments()).rows()
      }
      error.getMessage should include("from function")
    finally engine.close()
  }

  "two engines" should "keep functions of the same name separate at the same time" in {
    val first = SqlFunctions.builder().add("same", fn("echoDouble")).build()
    val second = SqlFunctions.builder().add("same", fn("twiceD")).build()
    val one = Engine.create(first)
    val two = Engine.create(second)
    try
      val left = one.sql("select same(amount) from payments order by id", payments()).rows()
      val right = two
        .prepare("select same(amount) from payments order by id")
        .run(payments(), java.util.Collections.emptyList(), QueryOptions.builder().build())
        .rows()
      left(0).values()(0) shouldBe java.lang.Double.valueOf(100.0)
      right(0).values()(0) shouldBe java.lang.Double.valueOf(200.0)
      val pool = java.util.concurrent.Executors.newFixedThreadPool(2)
      try
        val firstJob: Runnable = () => {
          (0 until 20).foreach { _ =>
            one
              .sql("select same(amount) from payments order by id", payments())
              .rows()(0)
              .values()(0) shouldBe java.lang.Double.valueOf(100.0)
          }
        }
        val secondJob: Runnable = () => {
          (0 until 20).foreach { _ =>
            two
              .sql("select same(amount) from payments order by id", payments())
              .rows()(0)
              .values()(0) shouldBe java.lang.Double.valueOf(200.0)
          }
        }
        val first = pool.submit(firstJob)
        val second = pool.submit(secondJob)
        first.get(30, TimeUnit.SECONDS)
        second.get(30, TimeUnit.SECONDS)
      finally pool.shutdownNow()
    finally
      one.close()
      two.close()
  }

  "a function that throws on one row" should "fail on many threads without hanging" in {
    val functions = SqlFunctions.builder().add("failOn", fn("failOn")).build()
    val table = Table
      .builder()
      .float64("x", Array.tabulate(20000)(index => if index == 12345 then 0.0 else index.toDouble))
      .build()
    val engine = Engine.create(functions)
    try
      val failure = intercept[IllegalArgumentException] {
        engine.sql("select failOn(x) from big", tableMap("big", table)).rows()
      }
      failure.getMessage should include("failOn")
      failure.getCause shouldBe a[java.lang.IllegalStateException]
    finally engine.close()
  }

  "optimizer off, the row path, and spill on" should "return the same rows" in {
    val functions = SqlFunctions
      .builder()
      .add("risk", fn("risk"))
      .add("bucket", fn("bucketLong"))
      .build()
    val confs = Vector(
      base,
      base.copy(optimize = false),
      base.copy(columnarExecution = false),
      base.copy(spillEnabled = true, spillBudgetBytes = 1L),
    )
    val expected = Vector(
      ("a", java.lang.Double.valueOf(0.0)),
      ("a", java.lang.Double.valueOf(1.0)),
      ("b", java.lang.Double.valueOf(2.0)),
      ("c", java.lang.Double.valueOf(0.5)),
    )
    confs.foreach { config =>
      val engine = Engine.createWithConfig(config, functions)
      try
        val rows = engine
          .sql(
            "select customer, risk(amount, customer) from payments order by customer, amount",
            payments(),
          )
          .rows()
        rows.map(row => (row.values()(0), row.values()(1))).toVector shouldBe expected
      finally engine.close()
    }
  }

  "a function that runs a Scarlet query" should "work or fail cleanly without hanging" in {
    val functions = SqlFunctions.builder().add("nested", fn("nested")).build()
    val engine = Engine.create(functions)
    try
      val rows = engine.sql("select nested(amount) from payments order by id", payments()).rows()
      rows.length shouldBe 4
      rows(0).values()(0) shouldBe java.lang.Double.valueOf(101.0)
    finally engine.close()
  }

  "cancellation" should "stop a query between batches while a slow function runs" in {
    UserFunctionFixtures.resetSlow()
    val functions = SqlFunctions.builder().add("slowFirst", fn("slowFirst")).build()
    val table = Table
      .builder()
      .float64("x", Array.tabulate(20000)(index => index.toDouble))
      .build()
    val tables = tableMap("t", table)
    val engine = Engine.create(functions)
    val cancellation = com.ewoodbury.scarlet.javaapi.Cancellation.create()
    val started = new CountDownLatch(1)
    val pool = java.util.concurrent.Executors.newSingleThreadExecutor()
    try
      val options = QueryOptions.builder().cancellation(cancellation).build()
      val future = pool.submit(() => {
        started.countDown()
        engine.sql("select slowFirst(x) from t", tables, options).rows().length
      })
      started.await(10, TimeUnit.SECONDS)
      Thread.sleep(30L)
      cancellation.cancel()
      val outcome: Int =
        try future.get(30, TimeUnit.SECONDS)
        catch
          case failed: java.util.concurrent.ExecutionException =>
            failed.getCause shouldBe a[CancellationException]
            0
      outcome shouldBe 0
    finally
      pool.shutdownNow()
      engine.close()
    ()
  }

  "text and binary results" should "count against the query memory limit" in {
    val functions = SqlFunctions
      .builder()
      .add("makeText", fn("makeText"))
      .add("makeBytes", fn("makeBytes"))
      .build()
    val table = Table.builder().int64("n", Array(50000L)).build()
    val tables = tableMap("t", table)
    val engine = Engine.create(functions)
    try
      val options = QueryOptions.builder().memoryLimitBytes(1024L).build()
      an[MemoryLimitExceededException] should be thrownBy
        engine.sql("select makeText(n) from t", tables, options).rows()
      an[MemoryLimitExceededException] should be thrownBy
        engine.sql("select makeBytes(n) from t", tables, options).rows()
    finally engine.close()
  }
