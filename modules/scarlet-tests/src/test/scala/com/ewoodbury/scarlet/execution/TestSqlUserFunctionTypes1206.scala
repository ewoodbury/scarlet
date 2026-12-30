package com.ewoodbury.scarlet.execution

import java.lang.invoke.MethodHandles
import java.util.UUID

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import userfunctions.UserFunctionFixtures

import com.ewoodbury.scarlet.javaapi.Table
import com.ewoodbury.scarlet.javaapi.sql.{Engine, SqlFunction, SqlFunctions}

@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
final class TestSqlUserFunctionTypes1206 extends AnyFlatSpec with Matchers:

  private def fn(name: String): SqlFunction =
    SqlFunction.of(MethodHandles.lookup(), classOf[UserFunctionFixtures], name)

  private def tableMap(name: String, table: Table): java.util.Map[String, Table] =
    val map = new java.util.HashMap[String, Table]()
    map.put(name, table)
    map

  "every supported type" should "round-trip values and nulls with the Java signature types" in {
    val present = Array(true, true, false, true)
    val ints = Array(0, 7, 0, -3)
    val longs = Array(0L, 1L << 40, 0L, -9L)
    val floats = Array(1.5f, -2.25f, 0.0f, 3.0f)
    val doubles = Array(1.5, -2.25, 0.0, 3.0)
    val bools = Array(true, false, true, true)
    val texts = Array("one", "two", "x", "four")
    val dates = Array(0, 100, 0, -5)
    val timestamps = Array(0L, 1700000000000000L, 0L, -1000000L)
    val times = Array(0L, 1000L, 0L, 3600000000L)
    val decimals = Array(1234L, -5678L, 0L, 9999L)
    val binaries =
      Array(Array[Byte](1, 2), Array[Byte](3), Array.emptyByteArray, Array[Byte](4, 5))
    val uuids = Array(UUID(1L, 2L), UUID(3L, 4L), UUID(0L, 0L), UUID(5L, 6L))

    val table = Table
      .builder()
      .int32("id", Array(10, 11, 12, 13))
      .nullableInt32("i", ints, present)
      .nullableInt64("l", longs, present)
      .nullableFloat32("f", floats, present)
      .nullableFloat64("d", doubles, present)
      .nullableBool("b", bools, present)
      .nullableUtf8("s", texts, present)
      .nullableDate("dt", dates, present)
      .nullableTimestamp("ts", timestamps, present)
      .nullableTime("tm", times, present)
      .nullableDecimal("dec", 10, 2, decimals, present)
      .nullableBinary("bin", binaries, present)
      .nullableUuid("u", uuids, present)
      .build()

    val functions = SqlFunctions
      .builder()
      .add("echoInt", fn("echoInt"))
      .add("echoLong", fn("echoLong"))
      .add("echoFloat", fn("echoFloat"))
      .add("echoDouble", fn("echoDouble"))
      .add("echoBool", fn("echoBool"))
      .add("echoText", fn("echoText"))
      .add("nextDate", fn("nextDate"))
      .add("nextInstant", fn("nextInstant"))
      .add("nextTime", fn("nextTime"))
      .add("echoDecimal", fn("echoDecimal").decimalResult(10, 2))
      .add("echoUuid", fn("echoUuid"))
      .add("echoBinary", fn("echoBinary"))
      .build()

    val engine = Engine.create(functions)
    try
      val result = engine.sql(
        """select id, echoInt(i), echoLong(l), echoFloat(f), echoDouble(d), echoBool(b),
          | echoText(s), nextDate(dt), nextInstant(ts), nextTime(tm), echoDecimal(dec),
          | echoUuid(u), echoBinary(bin)
          | from all_types order by id""".stripMargin,
        tableMap("all_types", table),
      )
      val rows = result.rows()
      rows.length shouldBe 4
      for row <- rows.indices do
        val values = rows(row).values()
        values(0) shouldBe java.lang.Integer.valueOf(10 + row)
        if present(row) then
          values(1) shouldBe java.lang.Integer.valueOf(ints(row))
          values(2) shouldBe java.lang.Long.valueOf(longs(row))
          values(3) shouldBe java.lang.Float.valueOf(floats(row))
          values(4) shouldBe java.lang.Double.valueOf(doubles(row))
          values(5) shouldBe java.lang.Boolean.valueOf(bools(row))
          values(6) shouldBe texts(row)
          values(7) shouldBe java.lang.Integer.valueOf(dates(row) + 1)
          values(8) shouldBe java.lang.Long.valueOf(timestamps(row) + 1000000L)
          values(9) shouldBe java.lang.Long.valueOf(times(row) + 1000L)
          values(10) shouldBe java.lang.Long.valueOf(decimals(row))
          values(11) shouldBe uuids(row)
          java.util.Arrays.equals(rows(row).bytes(12), binaries(row)) shouldBe true
        else (1 to 12).foreach { column => Option(values(column)).isEmpty shouldBe true }
    finally engine.close()
  }

  "a null literal argument" should "bind a null of the declared kind and return null" in {
    val table = Table.builder().int32("id", Array(1)).build()
    val functions = SqlFunctions
      .builder()
      .add("echoDouble", fn("echoDouble"))
      .add("echoLong", fn("echoLong"))
      .add("echoText", fn("echoText"))
      .add("echoBinary", fn("echoBinary"))
      .add("echoUuid", fn("echoUuid"))
      .add("echoDecimal", fn("echoDecimal").decimalResult(10, 2))
      .add("nextDate", fn("nextDate"))
      .build()
    val engine = Engine.create(functions)
    try
      val result = engine.sql(
        """select echoDouble(null), echoLong(null), echoText(null), echoBinary(null),
          | echoUuid(null), echoDecimal(null), nextDate(null) from t""".stripMargin,
        tableMap("t", table),
      )
      val values = result.rows()(0).values()
      (0 until values.length).foreach { column => Option(values(column)).isEmpty shouldBe true }
    finally engine.close()
  }

  "a String result" should "be null when the method returns null" in {
    val table = Table
      .builder()
      .nullableUtf8("s", Array("a", "x"), Array(true, false))
      .build()
    val functions = SqlFunctions
      .builder()
      .add("alwaysNull", fn("alwaysNull"))
      .add("textOrNull", fn("textOrNull"))
      .build()
    val engine = Engine.create(functions)
    try
      val rows = engine
        .sql("select alwaysNull(s), textOrNull(s) from t order by s", tableMap("t", table))
        .rows()
      rows.length shouldBe 2
      rows.indices.foreach(index => Option(rows(index).values()(0)).isEmpty shouldBe true)
      rows.map(_.values()(1)).count(value => Option(value).isEmpty) shouldBe 1
    finally engine.close()
  }

  "a case with a String result" should "not call the method on an unchosen arm" in {
    val table = Table.builder().utf8("s", Array("a", "b")).build()
    val functions = SqlFunctions
      .builder()
      .add("alwaysNull", fn("alwaysNull").acceptNulls())
      .add("echoText", fn("echoText"))
      .build()
    val engine = Engine.create(functions)
    try
      val rows = engine
        .sql(
          "select case when s = 'a' then 'chosen' else alwaysNull(s) end from t order by s",
          tableMap("t", table),
        )
        .rows()
      rows(0).values()(0) shouldBe "chosen"
      Option(rows(1).values()(0)).isEmpty shouldBe true
    finally engine.close()
  }

  "the common signatures" should "match a built-in expression over nulls and row-count breaks" in {
    val sizes = Array(0, 1, 4096, 8193, 131073, 300000)
    val functions = SqlFunctions
      .builder()
      .add("twiceD", fn("twiceD"))
      .add("twice", fn("twice"))
      .build()
    val engine = Engine.create(functions)
    try
      for size <- sizes do
        val doubles = Array.tabulate(size)(index => if index % 5 == 0 then 1.0 else index.toDouble)
        val longValues = Array.tabulate(size)(index => index.toLong * 3L)
        val present = Array.tabulate(size)(index => index % 7 != 0)
        val table = Table
          .builder()
          .nullableFloat64("d", doubles, present)
          .nullableInt64("l", longValues, present)
          .build()
        val result = engine.sql(
          "select twiceD(d) as fn, d * 2.0 as built, twice(l) as lfn, l * 2 as lbuilt from t",
          tableMap("t", table),
        )
        val cursor = result.openCursor()
        try
          var seen = 0
          while cursor.hasNext() do
            val batch = cursor.next()
            val fn = batch.column("fn")
            val built = batch.column("built")
            val lfn = batch.column("lfn")
            val lbuilt = batch.column("lbuilt")
            val rows = batch.rowCount()
            val fnValues = fn.doubleValues()
            val builtValues = built.doubleValues()
            val fnPresent = fn.present()
            val builtPresent = built.present()
            val lfnValues = lfn.longValues()
            val lbuiltValues = lbuilt.longValues()
            val lPresent = lfn.present()
            val lbuiltPresent = lbuilt.present()
            var row = 0
            while row < rows do
              val index = seen + row
              if present(index) then
                fnPresent(row) shouldBe true
                builtPresent(row) shouldBe true
                fnValues(row) shouldBe doubles(index) * 2.0
                builtValues(row) shouldBe doubles(index) * 2.0
                lPresent(row) shouldBe true
                lbuiltPresent(row) shouldBe true
                lfnValues(row) shouldBe longValues(index) * 2L
                lbuiltValues(row) shouldBe longValues(index) * 2L
              else
                fnPresent(row) shouldBe false
                builtPresent(row) shouldBe false
                lPresent(row) shouldBe false
                lbuiltPresent(row) shouldBe false
              row += 1
            seen += rows
          seen shouldBe size
        finally cursor.close()
    finally engine.close()
  }

  "non-templated object functions" should "skip nulls by default and pass null with acceptNulls" in {
    val table = Table
      .builder()
      .int32("id", Array(1, 2, 3))
      .nullableDate("dt", Array(10, 0, 20), Array(true, false, true))
      .build()
    val functions = SqlFunctions
      .builder()
      .add("strict_next", fn("strictNextDate"))
      .add("null_next", fn("nullableNextDate").acceptNulls())
      .build()
    val engine = Engine.create(functions)
    try
      val rows = engine
        .sql(
          "select id, strict_next(dt), null_next(dt) from t order by id",
          tableMap("t", table),
        )
        .rows()
      rows.length shouldBe 3
      rows(0).values()(1) shouldBe java.lang.Integer.valueOf(11)
      rows(0).values()(2) shouldBe java.lang.Integer.valueOf(11)
      Option(rows(1).values()(1)).isEmpty shouldBe true
      rows(1).values()(2) shouldBe java.lang.Integer.valueOf(0)
      rows(2).values()(1) shouldBe java.lang.Integer.valueOf(21)
      rows(2).values()(2) shouldBe java.lang.Integer.valueOf(21)
    finally engine.close()
  }

  "null API arguments" should "be refused with IllegalArgumentException" in {
    val nullHandle: java.lang.invoke.MethodHandle = null
    val nullName: String = null
    val nullFn: SqlFunction = null
    an[IllegalArgumentException] should be thrownBy SqlFunction.of(nullHandle)
    an[IllegalArgumentException] should be thrownBy
      SqlFunctions.builder().add(nullName, fn("echoInt"))
    an[IllegalArgumentException] should be thrownBy
      SqlFunctions.builder().add("x", nullFn)
  }
