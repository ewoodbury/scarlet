package externaluser

import java.lang.invoke.MethodHandles

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import userfunctions.FusedUserFixtures1364

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.Cell
import com.ewoodbury.scarlet.javaapi.sql.{Engine, SqlFunction, SqlFunctions, TableFunctions}
import com.ewoodbury.scarlet.javaapi.{ScarletEngine, Table}
import com.ewoodbury.scarlet.sql.withFunctionColumn

/** SQL and Dataset results for several numeric user functions in one projection. */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.IterableOps"),
)
final class TestFusedUserFunctions1364 extends AnyFunSuite with Matchers:

  private def function(name: String): SqlFunction =
    SqlFunction.of(MethodHandles.lookup(), classOf[FusedUserFixtures1364], name)

  private def functions: SqlFunctions =
    val greet = function("greet").acceptNulls()
    val tick = function("tick").notDeterministic()
    SqlFunctions
      .builder()
      .add("o1", function("o1"))
      .add("o2", function("o2"))
      .add("o3", function("o3"))
      .add("o4", function("o4"))
      .add("o5", function("o5"))
      .add("o6", function("o6"))
      .add("o7", function("o7"))
      .add("o8", function("o8"))
      .add("o9", function("o9"))
      .add("o10", function("o10"))
      .add("cheap", function("cheap"))
      .add("id", function("id"))
      .add("inc", function("inc"))
      .add("addI", function("addI"))
      .add("incL", function("incL"))
      .add("addL", function("addL"))
      .add("tick", tick)
      .add("boom", function("boom"))
      .add("greet", greet)
      .add("blank", function("blank"))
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

  private def nums: Table =
    Table.builder().float64("n", Array(1.0, 2.0)).float64("m", Array(10.0, 20.0)).build()

  test("eleven numeric functions and a two-argument call share one projection") {
    withEngine { engine =>
      val rows = engine
        .sql(
          "select o1(n), o2(n), o3(n), o4(n), o5(n), o6(n), o7(n), o8(n), o9(n), o10(n), " +
            "cheap(n, m) from t order by n",
          tables("t" -> nums),
        )
        .rows()
      rows.length shouldBe 2
      val first = rows(0).values()
      first(0) shouldBe java.lang.Double.valueOf(2.0)
      first(9) shouldBe java.lang.Double.valueOf(11.0)
      first(10) shouldBe java.lang.Double.valueOf(11.0)
      val second = rows(1).values()
      second(0) shouldBe java.lang.Double.valueOf(3.0)
      second(10) shouldBe java.lang.Double.valueOf(22.0)
    }
  }

  test("a dependent call reads the earlier function, and a built-in stays beside it") {
    withEngine { engine =>
      val rows = engine
        .sql("select n + 1, o1(n), o1(o1(n)) from t order by n", tables("t" -> nums))
        .rows()
      rows(0).values()(0) shouldBe java.lang.Double.valueOf(2.0)
      rows(0).values()(1) shouldBe java.lang.Double.valueOf(2.0)
      rows(0).values()(2) shouldBe java.lang.Double.valueOf(3.0)
    }
  }

  test("a cast between two calls stays with them") {
    val table = Table.builder().int32("i", Array(2, 4)).int32("j", Array(5, 6)).build()
    withEngine { engine =>
      val rows = engine
        .sql(
          "select o1(cast(i as double)), cheap(cast(i as double), cast(j as double)) from t order by i",
          tables("t" -> table),
        )
        .rows()
      rows(0).values()(0) shouldBe java.lang.Double.valueOf(3.0)
      rows(0).values()(1) shouldBe java.lang.Double.valueOf(7.0)
    }
  }

  test("int and long functions run together") {
    val table = Table.builder().int32("i", Array(2)).int64("l", Array(5L)).build()
    withEngine { engine =>
      val row = engine
        .sql("select inc(i), addI(i, i), incL(l), addL(l, l) from t", tables("t" -> table))
        .rows()(0)
      row.values()(0) shouldBe java.lang.Integer.valueOf(3)
      row.values()(1) shouldBe java.lang.Integer.valueOf(4)
      row.values()(2) shouldBe java.lang.Long.valueOf(6L)
      row.values()(3) shouldBe java.lang.Long.valueOf(10L)
    }
  }

  test("a filter keeps only the selected rows") {
    val table = Table.builder().float64("n", Array(-1.0, 0.0, 2.0)).build()
    withEngine { engine =>
      val rows = engine
        .sql("select o1(n), o2(n) from t where n > 0 order by n", tables("t" -> table))
        .rows()
      rows.length shouldBe 1
      rows(0).values()(0) shouldBe java.lang.Double.valueOf(3.0)
      rows(0).values()(1) shouldBe java.lang.Double.valueOf(4.0)
    }
  }

  test("null primitive inputs skip both calls") {
    val table = Table
      .builder()
      .nullableFloat64("n", Array(1.0, 0.0, 3.0), Array(true, false, true))
      .build()
    FusedUserFixtures1364.reset()
    withEngine { engine =>
      val rows = engine.sql("select tick(n), tick(n) from t", tables("t" -> table)).rows()
      rows.length shouldBe 3
      rows(0).values()(0) shouldBe java.lang.Double.valueOf(2.0)
      rows(0).values()(1) shouldBe java.lang.Double.valueOf(2.0)
      Option(rows(1).values()(0)).isEmpty shouldBe true
      Option(rows(1).values()(1)).isEmpty shouldBe true
      rows(2).values()(0) shouldBe java.lang.Double.valueOf(4.0)
      FusedUserFixtures1364.calls.get() shouldBe 4
    }
  }

  test("a case mask skips the unchosen arm of each call") {
    val table = Table.builder().float64("n", Array(1.0, 2.0, 3.0)).build()
    FusedUserFixtures1364.reset()
    withEngine { engine =>
      val rows = engine
        .sql(
          "select case when n <> 2 then tick(n) end, case when n <> 2 then tick(n) end from t order by n",
          tables("t" -> table),
        )
        .rows()
      rows(0).values()(0) shouldBe java.lang.Double.valueOf(2.0)
      rows(0).values()(1) shouldBe java.lang.Double.valueOf(2.0)
      Option(rows(1).values()(0)).isEmpty shouldBe true
      Option(rows(1).values()(1)).isEmpty shouldBe true
      rows(2).values()(0) shouldBe java.lang.Double.valueOf(4.0)
      rows(2).values()(1) shouldBe java.lang.Double.valueOf(4.0)
      FusedUserFixtures1364.calls.get() shouldBe 4
    }
  }

  test("acceptNulls passes a null string, and a null return stays null") {
    val table = Table
      .builder()
      .float64("n", Array(1.0, 2.0))
      .nullableUtf8("s", Array("x", "y"), Array(true, false))
      .build()
    withEngine { engine =>
      val rows = engine
        .sql("select o1(n), o2(n), greet(s), blank(s) from t order by n", tables("t" -> table))
        .rows()
      rows(0).values()(0) shouldBe java.lang.Double.valueOf(2.0)
      rows(0).values()(1) shouldBe java.lang.Double.valueOf(3.0)
      rows(0).values()(2) shouldBe "hi x"
      Option(rows(0).values()(3)).isEmpty shouldBe true
      rows(1).values()(2) shouldBe "none"
      Option(rows(1).values()(3)).isEmpty shouldBe true
    }
  }

  test("a thrown function keeps its name and cause") {
    withEngine { engine =>
      val failure = intercept[IllegalArgumentException] {
        engine.sql("select id(n), boom(n) from t", tables("t" -> nums)).rows()
      }
      failure.getMessage should include("boom")
      failure.getCause shouldBe a[IllegalStateException]
    }
  }

  test("an empty input and a false filter produce no rows") {
    val empty = Table.builder().float64("n", Array.empty[Double]).build()
    withEngine { engine =>
      engine.sql("select o1(n), o2(n) from t", tables("t" -> empty)).rows().length shouldBe 0
      engine
        .sql("select o1(n), o2(n) from t where n > 10", tables("t" -> nums))
        .rows()
        .length shouldBe 0
    }
  }

  test("chunk boundaries keep every row") {
    withEngine { engine =>
      val sizes = Array(4095, 4096, 8193)
      var index = 0
      while index < sizes.length do
        checkChunk(engine, sizes(index))
        index += 1
    }
  }

  private def checkChunk(engine: Engine, size: Int): Unit =
    val values = Array.tabulate(size)(_.toDouble)
    val table = Table.builder().float64("n", values).build()
    val rows = engine
      .sql("select count(*), sum(o1(n)), sum(o2(n)) from t", tables("t" -> table))
      .rows()
    val sumN = (size.toLong - 1L) * size.toLong / 2L
    rows.length shouldBe 1
    rows(0).values()(0) shouldBe java.lang.Long.valueOf(size.toLong)
    rows(0).values()(1) shouldBe java.lang.Double.valueOf((sumN + size).toDouble)
    rows(0).values()(2) shouldBe java.lang.Double.valueOf((sumN + 2L * size).toDouble)

  test("a left join and a full join skip calls on unmatched rows") {
    val left = Table.builder().int32("id", Array(1, 2, 3)).build()
    val right = Table.builder().int32("id", Array(1, 3, 4)).float64("v", Array(10.0, 30.0, 40.0)).build()
    val map = tables("l" -> left, "r" -> right)
    withEngine { engine =>
      val rows = engine
        .sql(
          "select l.id, o1(r.v), o2(r.v) from l left join r on l.id = r.id order by l.id",
          map,
        )
        .rows()
      rows.length shouldBe 3
      rows(0).values()(1) shouldBe java.lang.Double.valueOf(11.0)
      rows(0).values()(2) shouldBe java.lang.Double.valueOf(12.0)
      Option(rows(1).values()(1)).isEmpty shouldBe true
      Option(rows(1).values()(2)).isEmpty shouldBe true
      rows(2).values()(1) shouldBe java.lang.Double.valueOf(31.0)
      rows(2).values()(2) shouldBe java.lang.Double.valueOf(32.0)
      val full = engine
        .sql(
          "select l.id, o1(r.v), o2(r.v) from l full join r on l.id = r.id order by l.id nulls last",
          map,
        )
        .rows()
      full.length shouldBe 4
      full(0).values()(1) shouldBe java.lang.Double.valueOf(11.0)
      full(0).values()(2) shouldBe java.lang.Double.valueOf(12.0)
      Option(full(1).values()(1)).isEmpty shouldBe true
      Option(full(1).values()(2)).isEmpty shouldBe true
      full(2).values()(1) shouldBe java.lang.Double.valueOf(31.0)
      full(2).values()(2) shouldBe java.lang.Double.valueOf(32.0)
      Option(full(3).values()(0)).isEmpty shouldBe true
      full(3).values()(1) shouldBe java.lang.Double.valueOf(41.0)
      full(3).values()(2) shouldBe java.lang.Double.valueOf(42.0)
    }
  }

  test("repeated output names both run") {
    withEngine { engine =>
      val rows = engine
        .sql("select o1(n) as x, o2(n) as x from t order by n", tables("t" -> nums))
        .rows()
      rows(0).values()(0) shouldBe java.lang.Double.valueOf(2.0)
      rows(0).values()(1) shouldBe java.lang.Double.valueOf(3.0)
    }
  }

  test("dataset and table columns keep chained function results") {
    val data = Dataset.fromColumns(
      Vector(
        Column.float64("n", Array(1.0, 2.0)),
        Column.float64("m", Array(10.0, 20.0)),
        Column.nullableFloat64("z", Array(1.0, 0.0), Array(true, false)),
      ),
    )
    val scored = data
      .withFunctionColumn("a", function("o1"), "n")
      .withFunctionColumn("b", function("o1"), "a")
      .withFunctionColumn("c", function("cheap"), "n", "m")
    val rows = scored.collect().toVector
    rows.lift(0).map(_.cells.takeRight(3)) shouldBe Some(
      Vector(Cell.Float64(2.0), Cell.Float64(3.0), Cell.Float64(11.0)),
    )
    val withNull = data.withFunctionColumn("t", function("tick"), "z").collect().toVector
    withNull.lift(1).flatMap(_.cells.lastOption) shouldBe Some(Cell.Null)
    val thrown = intercept[IllegalArgumentException] {
      data.withFunctionColumn("bad", function("boom"), "n").collect()
    }
    thrown.getMessage should include("bad")
    val duplicate = intercept[Exception] {
      data.withFunctionColumn("n", function("o1"), "n").collect()
    }
    duplicate.getMessage should include("already")
    val table = Table.builder().float64("n", Array(1.0)).float64("m", Array(10.0)).build()
    val engine = ScarletEngine.create()
    try
      val out = TableFunctions.withColumn(
        TableFunctions.withColumn(table, "a", function("o1"), "n"),
        "c",
        function("cheap"),
        "n",
        "m",
      )
      val collected = engine.collect(out)
      collected(0).values()(2) shouldBe java.lang.Double.valueOf(2.0)
      collected(0).values()(3) shouldBe java.lang.Double.valueOf(11.0)
    finally engine.close()
  }
