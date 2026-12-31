package externaluser

import java.lang.invoke.MethodHandles

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import userfunctions.UserFunctionFixtures

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{ScarletUnsupportedFailure, ScarletUserFailure}
import com.ewoodbury.scarlet.javaapi.Table
import com.ewoodbury.scarlet.javaapi.sql.{Engine, SqlFunction, SqlFunctions}
import com.ewoodbury.scarlet.sql.*

/** Assignment 1341: user-function registration and binding errors are typed. */
final class TestUserFunctionErrors1341 extends AnyFunSuite with Matchers:

  private def function(owner: Class[?], name: String): SqlFunction =
    SqlFunction.of(MethodHandles.lookup(), owner, name)

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullLookup: MethodHandles.Lookup = null

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullHandle: java.lang.invoke.MethodHandle = null

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullName: String = null

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullFunction: SqlFunction = null

  private def user(action: => Unit): ScarletUserFailure =
    val thrown = intercept[ScarletUserFailure](action)
    thrown.getClass shouldBe classOf[ScarletUserFailure]
    thrown

  private def unsupported(action: => Unit): ScarletUnsupportedFailure =
    val thrown = intercept[ScarletUnsupportedFailure](action)
    thrown.getClass shouldBe classOf[ScarletUnsupportedFailure]
    thrown

  test("null arguments to SqlFunction.of are typed user failures") {
    val lookup = user(SqlFunction.of(nullLookup, classOf[UserFunctionFixtures], "twice"))
    lookup.getMessage shouldBe "SQL function lookup must not be null"
    val handle = user(SqlFunction.of(nullHandle))
    handle.getMessage shouldBe "SQL function handle must not be null"
  }

  test("null name or function at add time is a typed user failure") {
    val name =
      user(SqlFunctions.builder().add(nullName, function(classOf[UserFunctionFixtures], "twice")))
    name.getMessage shouldBe "SQL function name must not be null"
    val fn = user(SqlFunctions.builder().add("twice", nullFunction))
    fn.getMessage shouldBe "SQL function twice must not be null"
  }

  test("empty, duplicate, and built-in names are typed user failures") {
    val empty = user(
      SqlFunctions.builder().add("", function(classOf[UserFunctionFixtures], "twice")).build(),
    )
    empty.getMessage shouldBe "a SQL function name must not be empty"
    val duplicate = user(
      SqlFunctions
        .builder()
        .add("twice", function(classOf[UserFunctionFixtures], "twice"))
        .add("TWICE", function(classOf[UserFunctionFixtures], "twice"))
        .build(),
    )
    duplicate.getMessage shouldBe "SQL function name TWICE is registered twice"
    val builtin = user(
      SqlFunctions.builder().add("sum", function(classOf[UserFunctionFixtures], "twice")).build(),
    )
    builtin.getMessage shouldBe "SQL function name sum is a built-in function"
  }

  test("missing and overloaded methods are typed user failures with hints") {
    val missing = user(
      SqlFunctions.builder().add("nope", function(classOf[UserFunctionFixtures], "noSuch")).build(),
    )
    missing.getMessage shouldBe
      "method noSuch was not found on userfunctions.UserFunctionFixtures"
    val overloaded = user(
      SqlFunctions.builder().add("over", function(classOf[UserFunctionFixtures], "over")).build(),
    )
    overloaded.getMessage should include(
      "method over on userfunctions.UserFunctionFixtures is overloaded",
    )
    overloaded.getMessage should include("SqlFunction.of(lookup, owner, method, methodType)")
  }

  test("unsupported parameter types and too many parameters") {
    val bad = unsupported(
      SqlFunctions
        .builder()
        .add("bad", function(classOf[UserFunctionFixtures], "unsupported"))
        .build(),
    )
    bad.getMessage should include("SQL function bad has unsupported parameter type")
    bad.getMessage should include("short")
    val nine = user(
      SqlFunctions.builder().add("nine", function(classOf[UserFunctionFixtures], "nine")).build(),
    )
    nine.getMessage shouldBe "SQL function nine has 9 parameters; at most 8 are supported"
  }

  test("acceptNulls on all-primitive parameters is a typed user failure") {
    val thrown = user(
      SqlFunctions
        .builder()
        .add("echo", function(classOf[UserFunctionFixtures], "echoInt").acceptNulls())
        .build(),
    )
    thrown.getMessage should include("SQL function echo has only primitive parameters")
    thrown.getMessage should include("acceptNulls")
    thrown.getMessage should include("all-primitive")
  }

  test("BigDecimal results need decimalResult, and decimalResult checks its shape") {
    val missing = user(
      SqlFunctions
        .builder()
        .add("dec", function(classOf[UserFunctionFixtures], "echoDecimal"))
        .build(),
    )
    missing.getMessage shouldBe "SQL function dec returns BigDecimal; call decimalResult(precision, scale)"
    val invalid = user(
      SqlFunctions
        .builder()
        .add("dec", function(classOf[UserFunctionFixtures], "echoDecimal").decimalResult(10, 11))
        .build(),
    )
    invalid.getMessage should include("SQL function dec decimalResult is invalid")
    invalid.getCause shouldBe a[IllegalArgumentException]
    val wrongKind = user(
      SqlFunctions
        .builder()
        .add("echo", function(classOf[UserFunctionFixtures], "echoInt").decimalResult(10, 2))
        .build(),
    )
    wrongKind.getMessage shouldBe "SQL function echo does not return BigDecimal; decimalResult does not apply"
  }

  test("SQL binding reports the expected label and 1-based positions") {
    val functions = SqlFunctions
      .builder()
      .add("echo", function(classOf[UserFunctionFixtures], "echoInt"))
      .build()
    val engine = Engine.create(functions)
    val table = Table.builder().float64("amount", Array(1.0)).build()
    val tables = new java.util.HashMap[String, Table]()
    tables.put("t", table)
    try
      val arity = user(engine.sql("select echo(amount, amount) from t", tables))
      arity.getMessage shouldBe "function echo expects 1 arguments, found 2"
      val conversion = unsupported(engine.sql("select echo(amount) from t", tables))
      conversion.getMessage should include("function echo argument 1 is Float64; expected int")
    finally engine.close()
  }

  test("dataset function columns use the expected label, not the Java class name") {
    val risk = function(classOf[UserFunctionFixtures], "risk")
    val dataset = Dataset.fromColumns(Vector(Column.int32("count", Array(1))))
    val thrown = unsupported(dataset.withFunctionColumn("x", risk, "count", "count"))
    thrown.getMessage should include("function x argument 2 is Int32; expected String")
  }
