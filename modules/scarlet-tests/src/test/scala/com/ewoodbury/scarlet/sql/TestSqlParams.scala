package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, UuidRule, WideInput}
import com.ewoodbury.scarlet.execution.{SqlBatch, SqlQueryCheck}
import com.ewoodbury.scarlet.javaapi.sql.Sql as JavaSql
import com.ewoodbury.scarlet.javaapi.{QueryOptions as JavaQueryOptions, Table}

/**
 * `?` placeholders bound from [[SqlParam]] and from a Java list.
 *
 * A value converts to the column it is compared with. It is not parsed as SQL. Each supported
 * query checks optimize on, optimize off, and the row path. The fixture uses three partitions.
 */
@SuppressWarnings(Array("org.wartremover.warts.Null"))
class TestSqlParams extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val injection = "x'; drop table t; -- select"
  private val day = java.time.LocalDate.of(2020, 1, 15).toEpochDay.toInt
  private val stamp =
    java.time.LocalDateTime
      .of(2020, 1, 15, 1, 2, 3)
      .toEpochSecond(java.time.ZoneOffset.UTC) * 1000000L
  private val clock = (1L * 3600L + 2L * 60L + 3L) * 1000000L
  private val bytesA = BinaryBytes(Array[Byte](1, 2, 3))
  private val bytesB = BinaryBytes(Array[Byte](-1, 0))
  private val uuid1 = UuidRule.parse("00000000-0000-0000-0000-000000000001")
  private val uuid2 = UuidRule.parse("123e4567-e89b-12d3-a456-426614174000")
  private val uuid3 = UuidRule.parse("ffffffff-ffff-ffff-ffff-ffffffffffff")

  private val items: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5)),
      WideInput.longs("n", Array(10L, 20L, 30L, 40L, 50L)),
      WideInput.doubles("f", Array(1.5, 2.5, 1.5, 3.5, 4.5)),
      WideInput.floats("f32", Array(1.5f, 2.5f, 1.5f, 3.5f, 4.5f)),
      WideInput.bools("flag", Array(true, false, true, false, true)),
      WideInput.strings("name", Array("alice", "bob", "alice", "carol", injection)),
      WideInput.nullableStrings(
        "label",
        Array("alice", "bob", "carol", "dave", ""),
        Array(true, true, true, true, false),
      ),
      WideInput.decimals("amount", 4, 2, Array(150L, 250L, 150L, 0L, 100L)),
      WideInput.dates("day", Array(day, day + 1, day, day + 2, day + 3)),
      WideInput.timestamps(
        "ts",
        Array(stamp, stamp + 1000000L, stamp, stamp + 2000000L, stamp + 3000000L),
      ),
      WideInput.times(
        "clock",
        Array(clock, clock + 1000000L, clock, clock + 2000000L, clock + 3000000L),
      ),
      WideInput.binaries("blob", Array(bytesA, bytesB, bytesA, BinaryBytes.empty, bytesB)),
      WideInput.uuids(
        "idu",
        Array(uuid1._1, uuid2._1, uuid1._1, uuid3._1, uuid2._1),
        Array(uuid1._2, uuid2._2, uuid1._2, uuid3._2, uuid2._2),
      ),
    ),
    3,
  )

  private val amounts: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5)),
      WideInput.decimals("amount", 4, 2, Array(150L, 250L, 150L, 0L, 100L)),
    ),
    3,
  )

  private val tables: Map[String, Dataset[Row]] = Map("items" -> items)

  private val amountTables: Map[String, Dataset[Row]] = Map("amounts" -> amounts)

  private val paths: Vector[(Boolean, Boolean)] =
    Vector((true, true), (false, true), (true, false))

  private def ids(values: Int*): List[Vector[Cell]] =
    values.toList.map(value => Vector(Cell.Int32(value)))

  private def runRows(
      sql: String,
      params: Seq[SqlParam],
      input: Map[String, Dataset[Row]] = tables,
  ): List[Vector[Cell]] =
    Sql.run(sql, input, params, QueryOptions.default) match
      case QueryResult.Rows(result) => result.collect().toList.map(_.cells)
      case QueryResult.Value(Some(_), _) => fail(s"expected rows: $sql")

      case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def agree(
      sql: String,
      params: Seq[SqlParam],
      expected: List[Vector[Cell]],
      input: Map[String, Dataset[Row]] = tables,
  ): Unit =
    paths.foreach { (optimize, columnar) =>
      EngineConfig.set(base.copy(optimize = optimize, columnarExecution = columnar))
      withClue(s"optimize=$optimize columnar=$columnar $sql") {
        runRows(sql, params, input) shouldBe expected
      }
    }

  private def userError(sql: String, params: Seq[SqlParam], message: String): Unit =
    paths.foreach { (optimize, columnar) =>
      EngineConfig.set(base.copy(optimize = optimize, columnarExecution = columnar))
      val thrown = the[IllegalArgumentException] thrownBy runRows(sql, params)
      withClue(s"optimize=$optimize columnar=$columnar $sql") {
        thrown.getMessage shouldBe message
        thrown shouldBe a[ScarletUserFailure]
      }
    }

  private def unsupportedError(sql: String, params: Seq[SqlParam], message: String): Unit =
    paths.foreach { (optimize, columnar) =>
      EngineConfig.set(base.copy(optimize = optimize, columnarExecution = columnar))
      val thrown = the[IllegalArgumentException] thrownBy runRows(sql, params)
      withClue(s"optimize=$optimize columnar=$columnar $sql") {
        thrown.getMessage shouldBe message
        thrown shouldBe a[ScarletUnsupportedFailure]
      }
    }

  "a bound parameter" should "filter every supported kind" in {
    agree("select id from items where id = ?", Seq(SqlParam.Int(2)), ids(2))
    agree("select id from items where n = ?", Seq(SqlParam.Int(20)), ids(2))
    agree("select id from items where f = ?", Seq(SqlParam.Fractional(1.5)), ids(1, 3))
    agree("select id from items where f32 = ?", Seq(SqlParam.Fractional(1.5)), ids(1, 3))
    agree("select id from items where flag = ?", Seq(SqlParam.Bool(true)), ids(1, 3, 5))
    agree("select id from items where name = ?", Seq(SqlParam.Text("alice")), ids(1, 3))
    agree("select id from items where label = ?", Seq(SqlParam.Text("carol")), ids(3))
    agree(
      "select id from amounts where amount = ?",
      Seq(SqlParam.Fractional(1.5)),
      ids(1, 3),
      amountTables,
    )
    agree(
      "select id from amounts where amount = ?",
      Seq(SqlParam.Int(1)),
      ids(5),
      amountTables,
    )
    agree("select id from items where day = ?", Seq(SqlParam.Date(day)), ids(1, 3))
    agree("select id from items where day = ?", Seq(SqlParam.Text("2020-01-15")), ids(1, 3))
    agree("select id from items where ts = ?", Seq(SqlParam.Timestamp(stamp)), ids(1, 3))
    agree("select id from items where clock = ?", Seq(SqlParam.Time(clock)), ids(1, 3))
    agree("select id from items where blob = ?", Seq(SqlParam.Bytes(bytesA)), ids(1, 3))
    agree(
      "select id from items where idu = ?",
      Seq(SqlParam.Uuid(uuid1._1, uuid1._2)),
      ids(1, 3),
    )
    agree(
      "select id from items where name = ?",
      Seq(SqlParam.Uuid(uuid1._1, uuid1._2)),
      Nil,
    )
  }

  it should "keep no row when the parameter is null" in {
    val columns = Vector(
      "id",
      "n",
      "f",
      "f32",
      "flag",
      "name",
      "label",
      "amount",
      "day",
      "ts",
      "clock",
      "blob",
      "idu",
    )
    columns.foreach { column =>
      agree(s"select id from items where $column = ?", Seq(SqlParam.Null), Nil)
    }
  }

  it should "project a null case arm" in {
    agree(
      "select case when id = 1 then ? else name end from items where id = 1 or id = 2",
      Seq(SqlParam.Null),
      List(Vector(Cell.Null), Vector(Cell.Utf8("bob"))),
    )
    agree(
      "select case when id = 1 then ? else name end from items where id = 1",
      Seq(SqlParam.Text("zed")),
      List(Vector(Cell.Utf8("zed"))),
    )
  }

  it should "bind in list order and by a fixed index" in {
    agree(
      "select ?, id from items where name = ?",
      Seq(SqlParam.Text("mark"), SqlParam.Text("alice")),
      List(Vector(Cell.Utf8("mark"), Cell.Int32(1)), Vector(Cell.Utf8("mark"), Cell.Int32(3))),
    )
    agree(
      "select id from items where name = ?2 and id = ?1",
      Seq(SqlParam.Int(1), SqlParam.Text("alice")),
      ids(1),
    )
    agree(
      "select id from items where name in (?, ?)",
      Seq(SqlParam.Text("alice"), SqlParam.Text("carol")),
      ids(1, 3, 4),
    )
    agree(
      "select id from items where name in (?, ?)",
      Seq(SqlParam.Null, SqlParam.Text("bob")),
      ids(2),
    )
    agree(
      "select id from items where id between ? and ?",
      Seq(SqlParam.Int(2), SqlParam.Int(4)),
      ids(2, 3, 4),
    )
    agree(
      "select id from items where day between ? and ?",
      Seq(SqlParam.Date(day), SqlParam.Date(day + 1)),
      ids(1, 2, 3),
    )
  }

  it should "compare a string parameter as a value" in {
    agree("select id from items where name = ?", Seq(SqlParam.Text(injection)), ids(5))
    agree(
      "select ? from items where id = 5",
      Seq(SqlParam.Text(injection)),
      List(Vector(Cell.Utf8(injection))),
    )
    agree("select id from items where name = ?", Seq(SqlParam.Text("select")), Nil)
    agree(
      "select ? from items where id = 1",
      Seq(SqlParam.Text("2020-01-15")),
      List(Vector(Cell.Utf8("2020-01-15"))),
    )
    agree("select id from items where name = '?'", Seq.empty, Nil)
    agree("select id from items where id = 1", Seq.empty, ids(1))
  }

  it should "project an unbound-kind value as its own kind" in {
    agree(
      "select ? from items where id = 2",
      Seq(SqlParam.Int(20)),
      List(Vector(Cell.Int32(20))),
    )
    agree(
      "select ? from items where id = 2",
      Seq(SqlParam.Bool(false)),
      List(Vector(Cell.Bool(false))),
    )
    agree(
      "select ? from items where id = 2",
      Seq(SqlParam.Bytes(bytesB)),
      List(Vector(Cell.Binary(bytesB))),
    )
    agree(
      "select ? from items where id = 2",
      Seq(SqlParam.Time(clock)),
      List(Vector(Cell.Time(clock))),
    )
    agree(
      "select ? from items where id = 2",
      Seq(SqlParam.Uuid(uuid2._1, uuid2._2)),
      List(Vector(Cell.Uuid(uuid2._1, uuid2._2))),
    )
  }

  "a parameter count mismatch" should "be a user error" in {
    userError(
      "select id from items where name = ?",
      Seq.empty,
      "parameter count must be 1, found 0",
    )
    userError(
      "select id from items where name = ?",
      Seq(SqlParam.Text("alice"), SqlParam.Text("bob")),
      "parameter count must be 1, found 2",
    )
    userError(
      "select id from items where name = ?2",
      Seq(SqlParam.Text("alice")),
      "parameter index 2 is outside 1 to 1",
    )
    userError(
      "select id from items where name = ?1 and id = ?1",
      Seq(SqlParam.Text("alice"), SqlParam.Int(1)),
      "a sql parameter index is repeated",
    )
    userError(
      "select ? from items where id = 1",
      Seq(SqlParam.Null),
      "a null parameter needs a column",
    )
    userError(
      "select id from items where id = ?",
      Seq(SqlParam.Int(Long.MaxValue)),
      s"${Long.MaxValue} does not fit an int column",
    )
    userError(
      "select id from items where id = ?",
      Seq(SqlParam.Bool(true)),
      "a bool parameter is not a Int32",
    )
  }

  "LIMIT and OFFSET parameters" should "bind integer values and fixed indexes" in {
    agree("select id from items order by id limit ?", Seq(SqlParam.Int(2)), ids(1, 2))
    agree("select id from items order by id offset ?", Seq(SqlParam.Int(2)), ids(3, 4, 5))
    agree(
      "select id from items order by id limit ? offset ?",
      Seq(SqlParam.Int(2), SqlParam.Int(1)),
      ids(2, 3),
    )
    agree(
      "select id from items order by id limit ?1 offset ?2",
      Seq(SqlParam.Int(2), SqlParam.Int(1)),
      ids(2, 3),
    )
    agree(
      "select id from items order by id limit ?2 offset ?1",
      Seq(SqlParam.Int(1), SqlParam.Int(2)),
      ids(2, 3),
    )
    agree(
      "select id from items order by id fetch first ? rows only",
      Seq(SqlParam.Int(2)),
      ids(1, 2),
    )
    agree(
      "select id from items where id <= 3 union all select id from items where id >= 4 " +
        "order by id limit ? offset ?",
      Seq(SqlParam.Int(2), SqlParam.Int(1)),
      ids(2, 3),
    )
  }

  "bad LIMIT and OFFSET parameters" should "be user errors" in {
    userError(
      "select id from items limit ?",
      Seq(SqlParam.Int(-1)),
      "limit must not be negative",
    )
    userError(
      "select id from items offset ?",
      Seq(SqlParam.Int(-1)),
      "offset must not be negative",
    )
    userError("select id from items limit ?", Seq(SqlParam.Null), "limit must not be null")
    userError("select id from items offset ?", Seq(SqlParam.Null), "offset must not be null")
    userError(
      "select id from items limit ?",
      Seq(SqlParam.Text("2")),
      "limit must be an integer",
    )
    userError(
      "select id from items limit ?",
      Seq(SqlParam.Fractional(2.0)),
      "limit must be an integer",
    )
    userError(
      "select id from items offset ?",
      Seq(SqlParam.Bool(true)),
      "offset must be an integer",
    )
    userError(
      "select id from items fetch first ? rows only",
      Seq(SqlParam.Int(-1)),
      "limit must not be negative",
    )
    unsupportedError(
      "select id from items limit ?",
      Seq(SqlParam.Int(Long.MaxValue)),
      "LIMIT is not supported: \"LIMIT ?\" (line 1, column 22)",
    )
  }

  "unary minus parameters" should "bind integers, fractions, and nulls" in {
    agree("select id from items where id = -?", Seq(SqlParam.Int(-3)), ids(3))
    agree(
      "select id, -? as neg from items where id <= 2 order by id",
      Seq(SqlParam.Int(5)),
      List(Vector(Cell.Int32(1), Cell.Int32(-5)), Vector(Cell.Int32(2), Cell.Int32(-5))),
    )
    agree("select id from items where f = -?", Seq(SqlParam.Fractional(-1.5)), ids(1, 3))
    agree(
      "select id from amounts where amount = -?",
      Seq(SqlParam.Fractional(-1.5)),
      ids(1, 3),
      amountTables,
    )
    agree("select id from items where id = -?", Seq(SqlParam.Null), Nil)
    agree(
      "select id, -? as neg from items where id = 1",
      Seq(SqlParam.Null),
      List(Vector(Cell.Int32(1), Cell.Null)),
    )
    unsupportedError(
      "select -? from items where id = 1",
      Seq(SqlParam.Text("x")),
      "unary - of a text parameter is not supported",
    )
  }

  "COALESCE and NULLIF parameters" should "bind present, missing, and null values" in {
    agree(
      "select id, coalesce(label, ?) as x from items where id in (1, 5) order by id",
      Seq(SqlParam.Text("fallback")),
      List(Vector(Cell.Int32(1), Cell.Utf8("alice")), Vector(Cell.Int32(5), Cell.Utf8("fallback"))),
    )
    agree(
      "select id, coalesce(?, label) as x from items where id in (1, 5) order by id",
      Seq(SqlParam.Text("first")),
      List(Vector(Cell.Int32(1), Cell.Utf8("first")), Vector(Cell.Int32(5), Cell.Utf8("first"))),
    )
    agree(
      "select id, coalesce(label, ?) as x from items where id in (1, 5) order by id",
      Seq(SqlParam.Null),
      List(Vector(Cell.Int32(1), Cell.Utf8("alice")), Vector(Cell.Int32(5), Cell.Null)),
    )
    agree(
      "select id, coalesce(?, label) as x from items where id in (1, 5) order by id",
      Seq(SqlParam.Null),
      List(Vector(Cell.Int32(1), Cell.Utf8("alice")), Vector(Cell.Int32(5), Cell.Null)),
    )
    agree(
      "select id, coalesce(?, ?) as x from items where id = 1",
      Seq(SqlParam.Null, SqlParam.Text("b")),
      List(Vector(Cell.Int32(1), Cell.Utf8("b"))),
    )
    agree(
      "select id, nullif(label, ?) as x from items where id in (1, 2) order by id",
      Seq(SqlParam.Text("alice")),
      List(Vector(Cell.Int32(1), Cell.Null), Vector(Cell.Int32(2), Cell.Utf8("bob"))),
    )
    agree(
      "select id, nullif(label, ?) as x from items where id in (1, 2) order by id",
      Seq(SqlParam.Null),
      List(Vector(Cell.Int32(1), Cell.Utf8("alice")), Vector(Cell.Int32(2), Cell.Utf8("bob"))),
    )
    agree(
      "select id, nullif(?, name) as x from items where id in (1, 2) order by id",
      Seq(SqlParam.Text("alice")),
      List(Vector(Cell.Int32(1), Cell.Null), Vector(Cell.Int32(2), Cell.Utf8("alice"))),
    )
    agree(
      "select id, nullif(?, name) as x from items where id = 1",
      Seq(SqlParam.Null),
      List(Vector(Cell.Int32(1), Cell.Null)),
    )
    agree(
      "select id, nullif(?, ?) as x from items where id = 1",
      Seq(SqlParam.Text("a"), SqlParam.Text("b")),
      List(Vector(Cell.Int32(1), Cell.Utf8("a"))),
    )
    agree(
      "select id, nullif(id, ?) as x from items where id in (1, 2) order by id",
      Seq(SqlParam.Int(1)),
      List(Vector(Cell.Int32(1), Cell.Null), Vector(Cell.Int32(2), Cell.Int32(2))),
    )
    unsupportedError(
      "select id, coalesce(?, ?) as x from items where id = 1",
      Seq(SqlParam.Null, SqlParam.Null),
      "that function is not supported: \"coalesce(?, ?)\" (line 1, column 12)",
    )
  }

  "mixed placeholders" should "be rejected in either order" in {
    val message = "a sql statement cannot mix ? and ?n parameters"
    userError(
      "select id from items where name = ? and id = ?2",
      Seq(SqlParam.Text("alice"), SqlParam.Int(1)),
      message,
    )
    userError(
      "select id from items where id = ?2 and name = ?",
      Seq(SqlParam.Text("alice"), SqlParam.Int(1)),
      message,
    )
    agree(
      "select id from items where name = ?1 and id = ?2",
      Seq(SqlParam.Text("alice"), SqlParam.Int(1)),
      ids(1),
    )
  }

  "unsupported placeholder positions" should "name the construct" in {
    unsupportedError(
      "select id from items group by ?",
      Seq(SqlParam.Int(1)),
      "a sql parameter is not supported in GROUP BY",
    )
    unsupportedError(
      "select id from items where ?",
      Seq(SqlParam.Bool(true)),
      "a sql parameter is not supported in a WHERE condition",
    )
    unsupportedError(
      "select id from items where id = 1 or ?",
      Seq(SqlParam.Bool(true)),
      "a sql parameter is not supported as a boolean condition",
    )
    unsupportedError(
      "select name, count(*) as c from items group by name having ?",
      Seq(SqlParam.Bool(true)),
      "a sql parameter is not supported in HAVING",
    )
  }

  "Sql.explain" should "show the same bound value on every call" in {
    val sql = "select id from items where name = ?"
    val params = Seq(SqlParam.Text(injection))
    paths.foreach { (optimize, columnar) =>
      EngineConfig.set(base.copy(optimize = optimize, columnarExecution = columnar))
      val first = Sql.explain(sql, tables, params)
      val second = Sql.explain(sql, tables, params)
      withClue(s"optimize=$optimize columnar=$columnar") {
        first shouldBe second
        first should include(injection)
        first should not include ("?")
      }
    }
  }

  "the Java list overload" should "bind boxed values and refuse a foreign class" in {
    val table = Table
      .builder()
      .int32("id", Array(1, 2, 3))
      .utf8("name", Array("alice", "bob", "carol"))
      .date("day", Array(day, day + 1, day))
      .binary("blob", Array(bytesA.toArray, bytesB.toArray, bytesA.toArray))
      .uuid(
        "idu",
        Array(uuid1._1, uuid2._1, uuid1._1),
        Array(uuid1._2, uuid2._2, uuid1._2),
      )
      .build()
    val javaTables = new java.util.HashMap[String, Table]()
    val _ = javaTables.put("items", table)
    EngineConfig.set(base)
    val javaDefaults = JavaQueryOptions.builder().build()
    val params = new java.util.ArrayList[Object]()
    val _ = params.add(Integer.valueOf(2))
    val _ = params.add("bob")
    val matched =
      JavaSql.run(
        "select name from items where id = ? and name = ?",
        javaTables,
        params,
        javaDefaults,
      )
    matched.rows().toList.map(row => row.values().toList) shouldBe List(List("bob"))

    params.clear()
    val _ = params.add(java.time.LocalDate.of(2020, 1, 15))
    val dated = JavaSql.run("select id from items where day = ?", javaTables, params, javaDefaults)
    dated.rows().toList.map(row => row.values().toList) shouldBe List(
      List(Integer.valueOf(1)),
      List(Integer.valueOf(3)),
    )

    params.clear()
    val _ = params.add(java.util.UUID(uuid1._1, uuid1._2))
    val identified =
      JavaSql.run("select id from items where idu = ?", javaTables, params, javaDefaults)
    identified.rows().toList.map(row => row.values()(0)) shouldBe List(
      Integer.valueOf(1),
      Integer.valueOf(3),
    )

    params.clear()
    val _ = params.add(bytesA.toArray)
    val binary =
      JavaSql.run("select id from items where blob = ?", javaTables, params, javaDefaults)
    binary.rows().length shouldBe 2

    params.clear()
    val _ = params.add(null)
    val absent =
      JavaSql.run("select id from items where name = ?", javaTables, params, javaDefaults)
    absent.rows().length shouldBe 0

    params.clear()
    val _ = params.add(new java.math.BigDecimal("2"))
    val integral =
      JavaSql.run("select name from items where id = ?", javaTables, params, javaDefaults)
    integral.rows().toList.map(row => row.values().toList) shouldBe List(List("bob"))

    params.clear()
    val _ = params.add(new java.math.BigDecimal("1.5"))
    val scale = the[IllegalArgumentException] thrownBy {
      JavaSql.run("select id from items where id = ?", javaTables, params, javaDefaults)
    }
    scale.getMessage shouldBe "a decimal parameter must be an integer"
    scale shouldBe a[ScarletUserFailure]

    params.clear()
    val _ = params.add(new java.util.Date())
    val foreign = the[IllegalArgumentException] thrownBy {
      JavaSql.run("select id from items where id = ?", javaTables, params, javaDefaults)
    }
    foreign.getMessage shouldBe "parameter java.util.Date is not supported"
    foreign shouldBe a[ScarletUserFailure]

    val noParams: java.util.List[?] = null
    val missing = the[IllegalArgumentException] thrownBy {
      JavaSql.run("select id from items where id = ?", javaTables, noParams, javaDefaults)
    }
    missing.getMessage shouldBe "sql parameters must not be null"
    missing shouldBe a[ScarletUserFailure]

    params.clear()
    val _ = params.add(Integer.valueOf(2))
    val limited =
      JavaSql.run("select id from items order by id limit ?", javaTables, params, javaDefaults)
    limited.rows().toList.map(row => row.values().toList) shouldBe List(
      List(Integer.valueOf(1)),
      List(Integer.valueOf(2)),
    )

    params.clear()
    val _ = params.add(null)
    val badLimit = the[IllegalArgumentException] thrownBy {
      JavaSql.run("select id from items limit ?", javaTables, params, javaDefaults)
    }
    badLimit.getMessage shouldBe "limit must not be null"
    badLimit shouldBe a[ScarletUserFailure]

    val described = JavaSql.explain(
      "select name from items where name = ?",
      javaTables,
      java.util.List.of("bob"),
    )
    val again = JavaSql.explain(
      "select name from items where name = ?",
      javaTables,
      java.util.List.of("bob"),
    )
    described shouldBe again
    described should include("bob")
  }
