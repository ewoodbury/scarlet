package externaluser

import java.lang.invoke.MethodHandles

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import userfunctions.LambdaPredicateFixtures1629

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.javaapi.Table
import com.ewoodbury.scarlet.javaapi.sql.{Engine, SqlFunction, SqlFunctions}

/** Assignment 1629: SQL user predicates and Dataset lambda filters over a numeric chain. */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.IterableOps"),
)
final class TestLambdaPredicate1629Sql extends AnyFunSuite with Matchers:

  private def function(name: String): SqlFunction =
    SqlFunction.of(MethodHandles.lookup(), classOf[LambdaPredicateFixtures1629], name)

  private def functions: SqlFunctions =
    SqlFunctions
      .builder()
      .add("f1", function("f1"))
      .add("f2", function("f2"))
      .add("f3", function("f3"))
      .add("fall", function("fall"))
      .add("positive", function("positive"))
      .add("boom", function("boom"))
      .build()

  private def withEngine[A](body: Engine => A): A =
    val engine = Engine.create(functions)
    try body(engine)
    finally engine.close()

  private def tables(pairs: (String, Table)*): java.util.Map[String, Table] =
    val map = new java.util.HashMap[String, Table]()
    pairs.foreach { (name, table) =>
      map.put(name, table)
    }
    map

  private def count(engine: Engine, sql: String, table: Table): Long =
    engine.sql(sql, tables("t" -> table)).scalarValue()

  private def xs: Table =
    Table
      .builder()
      .float64("x", Array(0.0, 9.0, 10.0, 11.0, 20.0, 100.0))
      .build()

  test("a boolean predicate over a numeric chain matches its built-in equivalent") {
    withEngine { engine =>
      count(engine, "select count(*) from t where positive(f3(f2(f1(x))))", xs) shouldBe 3L
      count(engine, "select count(*) from t where (x + 1.0) * 1.01 - 2.0 > 10", xs) shouldBe 3L
      count(engine, "select count(*) from t where positive(fall(x))", xs) shouldBe 3L
    }
  }

  test("a null input is not counted and stays null") {
    val nullable =
      Table
        .builder()
        .nullableFloat64("x", Array(11.0, 0.0, 20.0), Array(true, false, true))
        .build()
    withEngine { engine =>
      count(engine, "select count(*) from t where positive(f3(f2(f1(x))))", nullable) shouldBe 2L
      val rows =
        engine.sql("select positive(f3(f2(f1(x)))) from t", tables("t" -> nullable)).rows()
      rows.length shouldBe 3
      rows(0).values()(0) shouldBe java.lang.Boolean.valueOf(true)
      Option(rows(1).values()(0)).isEmpty shouldBe true
      rows(2).values()(0) shouldBe java.lang.Boolean.valueOf(true)
    }
  }

  test("an empty input counts nothing") {
    val empty = Table.builder().float64("x", Array.empty[Double]).build()
    withEngine { engine =>
      count(engine, "select count(*) from t where positive(f3(f2(f1(x))))", empty) shouldBe 0L
    }
  }

  test("a throwing predicate keeps its name and cause") {
    withEngine { engine =>
      val failure = intercept[IllegalArgumentException] {
        engine.sql("select boom(x) from t", tables("t" -> xs)).rows()
      }
      failure.getMessage should include("boom")
      failure.getCause shouldBe a[IllegalStateException]
    }
  }

  test("Dataset lambda chain plus filter matches the built-in chain") {
    val values = Vector(0.0, 9.0, 10.0, 11.0, 20.0, 100.0)
    val kept = Dataset
      .from(values)
      .map(value => value + 1.0)
      .map(value => value * 1.01)
      .map(value => value - 2.0)
      .filter(_ > 10.0)
      .collect()
    kept shouldBe Vector(11.0, 20.0, 100.0).map(value => (value + 1.0) * 1.01 - 2.0)
  }
