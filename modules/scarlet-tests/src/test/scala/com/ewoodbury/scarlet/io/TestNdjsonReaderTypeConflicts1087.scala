package com.ewoodbury.scarlet.io

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.{ExecutionModuleSupport, SqlBatch, SqlQueryCheck}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1087: NDJSON fields whose types change between lines. The schema is explicit; a
 * missing key or a JSON `null` is a NULL, unknown keys are ignored, and a value of the wrong JSON
 * type is refused naming the field and the line. Good files are compared against the DuckDB oracle
 * through [[SqlQueryCheck.agreePaths]]; conflicting files pin the refusal messages. Nested objects
 * and arrays under a projected key are refused by name.
 */
final class TestNdjsonReaderTypeConflicts1087
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll
    with SqlBatch
    with SqlQueryCheck:

  override def beforeAll(): Unit =
    super.beforeAll()
    ExecutionModuleSupport.initialize()

  private val schema: Vector[ColumnField] = Vector(
    ColumnField("k", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("flag", ColumnKind.Bool),
  )

  private val good: List[String] = List(
    """{"k":1,"v":10,"name":"alpha","flag":true}""",
    """{"k":2,"v":20,"name":"beta","flag":false}""",
    """{"k":3,"name":"gamma"}""",
    """{"k":4,"v":null,"name":null,"flag":null}""",
    """{"k":5,"v":50,"name":"delta","flag":true,"extra":999}""",
    """{"k":6,"v":60,"name":"eps","flag":false}""",
    "",
    """{"k":7,"v":70,"name":"zeta","flag":true}""",
  )

  private def withFile(lines: List[String])(body: Path => Unit): Unit =
    val file = Files.createTempFile("ndjson-conflicts-1087", ".ndjson")
    try
      Files.write(file, lines.mkString("\n").getBytes(StandardCharsets.UTF_8))
      body(file)
    finally Files.deleteIfExists(file)

  private def agreeNdjson(sql: String, expected: List[Vector[Cell]]): Unit =
    withFile(good) { file =>
      val input = Map("t" -> NdjsonReader.read(file, schema))
      val _ = agreePaths(sql, expected, input)
    }

  private def refusedNdjson(lines: List[String], needle: String, sql: String): Unit =
    withFile(lines) { file =>
      val thrown = the[IllegalArgumentException] thrownBy {
        Sql.run(sql, Map("t" -> NdjsonReader.read(file, schema))) match
          case QueryResult.Rows(rows) => val _ = rows.collect()
          case QueryResult.Value(Some(_), _) => fail("expected rows")
          case QueryResult.Value(None, _) => fail("expected a scalar value")
      }
      thrown.getMessage should include(needle)
    }

  "a good file" should "select every field, with missing and null values as NULL" in {
    agreeNdjson(
      "select k, v, name, flag from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Utf8("alpha"), Cell.Bool(true)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Utf8("beta"), Cell.Bool(false)),
        Vector(Cell.Int32(3), Cell.Null, Cell.Utf8("gamma"), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null, Cell.Null, Cell.Null),
        Vector(Cell.Int32(5), Cell.Int32(50), Cell.Utf8("delta"), Cell.Bool(true)),
        Vector(Cell.Int32(6), Cell.Int32(60), Cell.Utf8("eps"), Cell.Bool(false)),
        Vector(Cell.Int32(7), Cell.Int32(70), Cell.Utf8("zeta"), Cell.Bool(true)),
      ),
    )
  }

  "a good file" should "sum and count, skipping NULLs" in {
    agreeNdjson("select sum(v), count(*) from t", List(Vector(Cell.Int64(210), Cell.Int64(7))))
  }

  "a good file" should "find the NULL values" in {
    agreeNdjson(
      "select k from t where v is null order by k",
      List(Vector(Cell.Int32(3)), Vector(Cell.Int32(4))),
    )
  }

  "a good file" should "find the NULL booleans" in {
    agreeNdjson(
      "select k, flag from t where flag is null order by k",
      List(Vector(Cell.Int32(3), Cell.Null), Vector(Cell.Int32(4), Cell.Null)),
    )
  }

  "a good file" should "filter on the numeric field" in {
    agreeNdjson(
      "select k, v from t where v > 20 order by k",
      List(
        Vector(Cell.Int32(5), Cell.Int32(50)),
        Vector(Cell.Int32(6), Cell.Int32(60)),
        Vector(Cell.Int32(7), Cell.Int32(70)),
      ),
    )
  }

  "a good file" should "filter on the text field with LIKE" in {
    agreeNdjson(
      "select k, name from t where name like 'a%' order by k",
      List(Vector(Cell.Int32(1), Cell.Utf8("alpha"))),
    )
  }

  "negative values" should "read as-is" in {
    withFile(List("""{"k":-3,"v":-10,"name":"neg","flag":false}""")) { file =>
      val _ = agreePaths(
        "select k, v, name, flag from t order by k",
        List(Vector(Cell.Int32(-3), Cell.Int32(-10), Cell.Utf8("neg"), Cell.Bool(false))),
        Map("t" -> NdjsonReader.read(file, schema)),
      )
    }
  }

  "an Int64 field" should "accept a value outside the Int32 range" in {
    withFile(List("""{"k":1,"v":2147483648,"name":"big"}""")) { file =>
      val longSchema =
        Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Int64))
      val _ = agreePaths(
        "select k, v from t order by k",
        List(Vector(Cell.Int32(1), Cell.Int64(2147483648L))),
        Map("t" -> NdjsonReader.read(file, longSchema)),
      )
    }
  }

  "a Float64 field" should "accept a decimal" in {
    withFile(List("""{"k":1,"v":10.5,"name":"dec"}""")) { file =>
      val doubleSchema =
        Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Float64))
      val _ = agreePaths(
        "select k, v from t order by k",
        List(Vector(Cell.Int32(1), Cell.Float64(10.5))),
        Map("t" -> NdjsonReader.read(file, doubleSchema)),
      )
    }
  }

  "an empty file" should "publish nothing" in {
    withFile(List.empty) { file =>
      val _ = agreePaths(
        "select k, v from t order by k",
        List.empty,
        Map("t" -> NdjsonReader.read(file, schema)),
      )
    }
  }

  "a file of blank lines only" should "publish nothing" in {
    withFile(List("", "")) { file =>
      val _ = agreePaths(
        "select k, v from t order by k",
        List.empty,
        Map("t" -> NdjsonReader.read(file, schema)),
      )
    }
  }

  "a string where an Int32 is declared" should "be refused by name" in {
    refusedNdjson(
      List("""{"k":1,"v":"ten","name":"alpha"}"""),
      "line 1: column 'v' is Int32, found a string",
      "select k, v from t order by k",
    )
  }

  "a boolean where an Int32 is declared" should "be refused by name" in {
    refusedNdjson(
      List("""{"k":1,"v":true,"name":"alpha"}"""),
      "line 1: column 'v' is Int32, found a boolean",
      "select k, v from t order by k",
    )
  }

  "a decimal where an Int32 is declared" should "be refused by name" in {
    refusedNdjson(
      List("""{"k":1,"v":10.5,"name":"alpha"}"""),
      "line 1, column 'v': 10.5: not a decimal digit",
      "select k, v from t order by k",
    )
  }

  "a number where a string is declared" should "be refused by name" in {
    refusedNdjson(
      List("""{"k":1,"v":10,"name":42}"""),
      "line 1: column 'name' is Utf8, found a number",
      "select k, name from t order by k",
    )
  }

  "a string where a boolean is declared" should "be refused by name" in {
    refusedNdjson(
      List("""{"k":1,"v":10,"flag":"yes"}"""),
      "line 1: column 'flag' is Bool, found a string",
      "select k, flag from t order by k",
    )
  }

  "a value outside the Int32 range" should "be refused by name" in {
    refusedNdjson(
      List("""{"k":1,"v":2147483648,"name":"big"}"""),
      "line 1, column 'v': 2147483648: outside the Int32 range",
      "select k, v from t order by k",
    )
  }

  "a conflict on the second line" should "name the line" in {
    refusedNdjson(
      List("""{"k":1,"v":10}""", """{"k":2,"v":"bad"}"""),
      "line 2: column 'v' is Int32, found a string",
      "select k, v from t order by k",
    )
  }

  "a nested object under a projected key" should "be refused by name" in {
    refusedNdjson(
      List("""{"k":1,"v":10,"name":{"x":1}}"""),
      "column 'name' is nested JSON",
      "select k, name from t order by k",
    )
  }

  "a nested array under a projected key" should "be refused by name" in {
    refusedNdjson(
      List("""{"k":1,"v":[1,2],"name":"alpha"}"""),
      "column 'v' is nested JSON",
      "select k, v from t order by k",
    )
  }

  "a duplicate key" should "be refused by name" in {
    refusedNdjson(
      List("""{"k":1,"k":2,"v":10}"""),
      "line 1: duplicate key 'k'",
      "select k, v from t order by k",
    )
  }

  "grouping by a boolean column" should "be refused by name" in {
    withFile(good) { file =>
      val thrown = the[IllegalArgumentException] thrownBy {
        Sql.run(
          "select flag, count(*) from t group by flag order by flag",
          Map("t" -> NdjsonReader.read(file, schema)),
        ) match
          case QueryResult.Rows(rows) => val _ = rows.collect()
          case QueryResult.Value(Some(_), _) => fail("expected rows")
          case QueryResult.Value(None, _) => fail("expected a scalar value")
      }
      thrown.getMessage should include("group key Bool is not supported")
    }
  }
