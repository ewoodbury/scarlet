package com.ewoodbury.scarlet.io

import java.io.ByteArrayInputStream
import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.math.BigDecimal
import java.nio.charset.StandardCharsets
import java.sql.{ResultSet, ResultSetMetaData, SQLFeatureNotSupportedException, Types}
import java.time.{LocalDate, LocalDateTime, ZoneOffset}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Edge cases for the allocation-light readers: JDBC cells that arrive as `null` without `wasNull`,
 * typed-object refusal falling back to the classic getters, and NDJSON keys with escapes,
 * duplicates, unknown keys, and empty objects.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.AsInstanceOf",
  ),
)
class TestReaderCellAllocations_758 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  // A lying driver: getters return null but wasNull stays false, and the typed object
  // view is refused so the classic getters run.
  private final class LyingResultSet(
      val columns: Array[(String, Int, String, Int, Int)],
      val rows: Array[Array[AnyRef]],
  ):
    private var rowIndex = -1
    private var closes = 0
    private var wasNullFlag = false

    def closeCount: Int = closes

    private def valueAt(ordinal: Int): AnyRef =
      val value = rows(rowIndex)(ordinal - 1)
      wasNullFlag = value == null
      value

    private def lying(name: String, value: AnyRef): Boolean =
      value == null && (name == "getString" || name == "getBigDecimal" || name == "getTimestamp")

    private val handler = new InvocationHandler:
      def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef =
        method.getName match
          case "next" =>
            rowIndex += 1
            Boolean.box(rowIndex < rows.length)
          case "close" =>
            closes += 1
            null
          case "getMetaData" =>
            val meta = new InvocationHandler:
              def invoke(proxy: AnyRef, m: Method, a: Array[AnyRef]): AnyRef =
                m.getName match
                  case "getColumnCount" => Integer.valueOf(columns.length)
                  case "getColumnLabel" | "getColumnName" =>
                    columns(((a(0).asInstanceOf[Integer]).intValue() - 1))._1
                  case "getColumnType" =>
                    Integer.valueOf(columns(((a(0).asInstanceOf[Integer]).intValue() - 1))._2)
                  case "getColumnTypeName" =>
                    columns(((a(0).asInstanceOf[Integer]).intValue() - 1))._3
                  case "getPrecision" =>
                    Integer.valueOf(columns(((a(0).asInstanceOf[Integer]).intValue() - 1))._4)
                  case "getScale" =>
                    Integer.valueOf(columns(((a(0).asInstanceOf[Integer]).intValue() - 1))._5)
                  case other => throw new UnsupportedOperationException(other)
            Proxy.newProxyInstance(
              getClass.getClassLoader,
              Array(classOf[ResultSetMetaData]),
              meta,
            )
          case "wasNull" => Boolean.box(wasNullFlag)
          case "getObject" if args != null && args.length == 2 =>
            val value = valueAt(((args(0).asInstanceOf[Integer]).intValue()))
            if value == null then null
            else if args(1).asInstanceOf[Class[?]].isInstance(value) then value
            else throw new SQLFeatureNotSupportedException("typed object view refused")
          case name if name.startsWith("get") =>
            val value = valueAt(((args(0).asInstanceOf[Integer]).intValue()))
            if lying(name, value) then wasNullFlag = false
            convert(name, value)
          case other => throw new UnsupportedOperationException(other)

    private def convert(name: String, value: AnyRef): AnyRef =
      if value == null then null
      else
        name match
          case "getString" => value.asInstanceOf[String]
          case "getBigDecimal" => value.asInstanceOf[BigDecimal]
          case "getDate" => value.asInstanceOf[java.sql.Date]
          case "getTimestamp" => value.asInstanceOf[java.sql.Timestamp]
          case other => throw new UnsupportedOperationException(other)

    def resultSet(): ResultSet =
      Proxy
        .newProxyInstance(
          getClass.getClassLoader,
          Array(classOf[ResultSet]),
          handler,
        )
        .asInstanceOf[ResultSet]

  "a JDBC driver returning null without wasNull" should "read those cells as absent" in {
    val day = LocalDate.of(2024, 2, 29)
    val civil = LocalDateTime.of(2024, 2, 29, 12, 34, 56, 123_456_000)
    val source = new LyingResultSet(
      Array(
        ("name", Types.VARCHAR, "VARCHAR", 0, 0),
        ("amount", Types.DECIMAL, "DECIMAL", 10, 2),
        ("day", Types.DATE, "DATE", 0, 0),
        ("ts", Types.TIMESTAMP, "TIMESTAMP", 0, 0),
      ),
      Array(
        Array[AnyRef](null, null, null, null),
        Array[AnyRef]("ada", new BigDecimal("123.45"), java.sql.Date.valueOf(day), civil),
      ),
    )
    val rows =
      Dataset.fromSource(Jdbc.source(source.resultSet(), chunkRows = 1)).collect().toVector
    rows should have size 2
    rows.headOption.getOrElse(fail("expected rows")).cells shouldBe Vector.fill(4)(Cell.Null)
    rows.lift(1).getOrElse(fail("expected second row")).cells shouldBe Vector(
      Cell.Utf8("ada"),
      Cell.Decimal(10, 2, 12345L),
      Cell.Date(day.toEpochDay.toInt),
      Cell.Timestamp(
        Math.addExact(
          Math.multiplyExact(civil.toInstant(ZoneOffset.UTC).getEpochSecond, 1_000_000L),
          (civil.toInstant(ZoneOffset.UTC).getNano / 1000).toLong,
        ),
      ),
    )
    source.closeCount shouldBe 1
  }

  "an NDJSON key with an escape" should "still match its column" in {
    val schema = Vector(ColumnField("i d", ColumnKind.Int32), ColumnField("name", ColumnKind.Utf8))
    // The JSON text holds a single backslash before `u0020` / `u0061`.
    val spaceKey = "{\"i" + "\\" + "u0020d\":1,\"name\":\"ada\"}" + "\n"
    IoTestSupport.cellsOf(read(spaceKey, schema)) shouldBe Vector(
      Vector(Cell.Int32(1), Cell.Utf8("ada")),
    )
    val letterKey = "{\"n" + "\\" + "u0061me\":\"bob\"}" + "\n"
    IoTestSupport.cellsOf(read(letterKey, schema)) shouldBe Vector(
      Vector(Cell.Null, Cell.Utf8("bob")),
    )
  }

  "NDJSON duplicate, unknown, and empty-object keys" should "keep their current behavior" in {
    val schema = Vector(ColumnField("id", ColumnKind.Int32), ColumnField("name", ColumnKind.Utf8))
    IoTestSupport.cellsOf(read("{}\n", schema)) shouldBe Vector(Vector(Cell.Null, Cell.Null))
    IoTestSupport.cellsOf(read("""{"unknown":1,"id":2}""" + "\n", schema)) shouldBe Vector(
      Vector(Cell.Int32(2), Cell.Null),
    )
    val duplicate = the[IllegalArgumentException] thrownBy read(
      """{"id":1,"id":2}""" + "\n",
      schema,
    )
    duplicate.getMessage should include("duplicate key 'id'")
    val escapedDuplicate = the[IllegalArgumentException] thrownBy read(
      "{\"id\":1,\"" + "\\" + "u0069d\":2}" + "\n",
      schema,
    )
    escapedDuplicate.getMessage should include("duplicate key 'id'")
  }

  "NDJSON malformed fields" should "fail the way main does" in {
    val schema = Vector(
      ColumnField("id", ColumnKind.Int32),
      ColumnField("amount", ColumnKind.Decimal(10, 2)),
      ColumnField("flag", ColumnKind.Bool),
      ColumnField("d", ColumnKind.Date),
      ColumnField("ts", ColumnKind.Timestamp),
      ColumnField("tm", ColumnKind.Time),
      ColumnField("u", ColumnKind.Uuid),
      ColumnField("name", ColumnKind.Utf8),
      ColumnField("score", ColumnKind.Float64),
    )
    def bad(text: String, expected: String): Unit =
      val thrown = the[IllegalArgumentException] thrownBy read(text, schema)
      thrown.getMessage should include(expected)
    // Bad numbers and wrong JSON types for a projected key.
    bad("""{"id":2147483648}""" + "\n", "column 'id': 2147483648: outside the Int32 range")
    bad("""{"id":1.5}""" + "\n", "column 'id': 1.5: not a decimal digit")
    bad("""{"id":01}""" + "\n", "column 'id' is not a JSON number: 01")
    bad("""{"id":1.}""" + "\n", "column 'id' is not a JSON number: 1.")
    bad("""{"id":1e}""" + "\n", "column 'id' is not a JSON number: 1e")
    bad("""{"id":"+1"}""" + "\n", "column 'id' is Int32, found a string")
    bad("""{"id":"1"}""" + "\n", "column 'id' is Int32, found a string")
    bad("""{"id":true}""" + "\n", "column 'id' is Int32, found a boolean")
    bad("""{"id":{}}""" + "\n", "column 'id' is nested JSON, which Scarlet does not read")
    bad("""{"id":[1]}""" + "\n", "column 'id' is nested JSON, which Scarlet does not read")
    bad("""{"amount":1.234}""" + "\n", "column 'amount': 1.234: more than 2 fractional digits")
    bad(
      """{"amount":999999999999}""" + "\n",
      "column 'amount': 999999999999: does not fit precision 10",
    )
    bad("""{"flag":"true"}""" + "\n", "column 'flag' is Bool, found a string")
    bad("""{"flag":1}""" + "\n", "column 'flag' is Bool, found a number")
    bad("""{"d":20240115}""" + "\n", "column 'd' is Date, found a number")
    bad("""{"d":"2024-02-30"}""" + "\n", "column 'd': '2024-02-30': not a DATE")
    bad("""{"ts":"2024-01-15T25:00:00"}""" + "\n", "not a TIMESTAMP")
    bad("""{"tm":"24:00:00"}""" + "\n", "not a TIME, expected HH:MM:SS[.ffffff]")
    bad(
      """{"u":"550e8400-e29b-41d4-a716-44665544000z"}""" + "\n",
      "is not a hex digit in a UUID text",
    )
    bad("""{"u":1}""" + "\n", "column 'u' is Uuid, found a number")
    bad("""{"name":5}""" + "\n", "column 'name' is Utf8, found a number")
    bad("""{"score":NaN}""" + "\n", "unexpected value 'N' for key 'score'")
    bad("""{"score":Infinity}""" + "\n", "unexpected value 'I' for key 'score'")
    // Truncated and misshapen records.
    bad("""{"id":1""" + "\n", "unexpected end of the record")
    bad("""{"id":""", "unexpected end of the record")
    bad("""{"id" 1}""" + "\n", "expected ':' after key 'id'")
    bad("""{"id":1,}""" + "\n", "trailing comma in the JSON object")
    bad("""{"id":1} extra""" + "\n", "trailing text after the JSON object")
    bad("""[1,2]""" + "\n", "a record must be one JSON object")
    bad("""{"id":tru}""" + "\n", "expected 'true'")
    bad("{\"na" + "\\" + "qme\":\"x\"}" + "\n", "invalid escape '\\q'")
    bad("{\"id\":1,\"name\":\"" + "\\" + "u00\"}" + "\n", "invalid unicode escape")
    bad("""{"id":1,"name":"ada""" + "\n", "unexpected end of the record")
    // Accepted shapes keep their main results: nulls, the Int32 floor, and unknown
    // keys whose values are skipped, even nested ones.
    IoTestSupport.cellsOf(read("""{"id":null,"flag":null}""" + "\n", schema)) shouldBe Vector(
      Vector.fill(9)(Cell.Null),
    )
    IoTestSupport
      .cellsOf(read("""{"id":-2147483648}""" + "\n", schema))
      .headOption
      .map(_.lift(0)) shouldBe
      Some(Some(Cell.Int32(Int.MinValue)))
    IoTestSupport
      .cellsOf(read("""{"unknown":{"x":},"id":2}""" + "\n", schema))
      .headOption
      .map(_.lift(0)) shouldBe
      Some(Some(Cell.Int32(2)))
    IoTestSupport.cellsOf(read("""{"id ":1}""" + "\n", schema)) shouldBe Vector(
      Vector.fill(9)(Cell.Null),
    )
  }

  private def read(text: String, schema: Vector[ColumnField]): Dataset[Row] =
    NdjsonReader.read(
      new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)),
      schema,
    )
