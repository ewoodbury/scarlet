package externaluser

import java.math.BigDecimal
import java.sql.{SQLException, Types}
import java.time.*
import java.util.UUID

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.io.Jdbc
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * The JDBC ResultSet adapter from outside the scarlet packages: every supported SQL type and null,
 * projection, limit without over-reading, close on completion/early stop/error, unsupported type
 * refusal, and the Java facade over the same adapter.
 */
class JdbcExternal extends AnyFunSuite with Matchers:

  ExecutionModuleSupport.initialize()

  private def column(name: String, sqlType: Int, typeName: String): JdbcTestSupport.Column =
    new JdbcTestSupport.Column(name, sqlType, typeName)

  private def column(
      name: String,
      sqlType: Int,
      typeName: String,
      precision: Int,
      scale: Int,
  ): JdbcTestSupport.Column =
    new JdbcTestSupport.Column(name, sqlType, typeName, precision, scale)

  private def stub(
      columns: Array[JdbcTestSupport.Column],
      rows: Array[Array[AnyRef]],
  ): JdbcTestSupport.Stub =
    new JdbcTestSupport.Stub(columns, rows)

  private def micros(instant: java.time.Instant): Long =
    Math.addExact(
      Math.multiplyExact(instant.getEpochSecond, 1_000_000L),
      (instant.getNano / 1000).toLong,
    )

  test("every supported JDBC type round-trips and SQL null is an absent cell") {
    val uuid = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
    val otherUuid = UUID.fromString("ffeeddcc-bbaa-9988-7766-554433221100")
    val local = LocalDateTime.of(2024, 2, 29, 12, 34, 56, 123_456_000)
    val zoned = OffsetDateTime.of(2024, 2, 29, 12, 34, 56, 123_456_000, ZoneOffset.ofHours(2))
    val columns = Array(
      column("flag", Types.BOOLEAN, "BOOLEAN"),
      column("tiny", Types.TINYINT, "TINYINT"),
      column("small", Types.SMALLINT, "SMALLINT"),
      column("i", Types.INTEGER, "INTEGER"),
      column("big", Types.BIGINT, "BIGINT"),
      column("real", Types.REAL, "REAL"),
      column("flt", Types.FLOAT, "FLOAT"),
      column("dbl", Types.DOUBLE, "DOUBLE"),
      column("varchar", Types.VARCHAR, "VARCHAR"),
      column("char", Types.CHAR, "CHAR"),
      column("longvarchar", Types.LONGVARCHAR, "LONGVARCHAR"),
      column("nvarchar", Types.NVARCHAR, "NVARCHAR"),
      column("nchar", Types.NCHAR, "NCHAR"),
      column("amount", Types.DECIMAL, "DECIMAL", 10, 2),
      column("day", Types.DATE, "DATE"),
      column("clock", Types.TIME, "TIME"),
      column("ts", Types.TIMESTAMP, "TIMESTAMP"),
      column("tsz", Types.TIMESTAMP_WITH_TIMEZONE, "TIMESTAMP_WITH_TIMEZONE"),
      column("bin", Types.VARBINARY, "VARBINARY"),
      column("uuid", Types.OTHER, "UUID"),
      column("uuidObj", Types.OTHER, "OTHER"),
    )
    val values = Array[AnyRef](
      Boolean.box(true),
      Integer.valueOf(7),
      Integer.valueOf(32000),
      Integer.valueOf(123456),
      java.lang.Long.valueOf(9_000_000_000L),
      java.lang.Float.valueOf(1.5f),
      java.lang.Float.valueOf(2.25f),
      java.lang.Double.valueOf(3.125d),
      "hello",
      "C",
      "long",
      "nv",
      "N",
      new BigDecimal("123.45"),
      LocalDate.of(2024, 2, 29),
      LocalTime.of(12, 34, 56),
      java.sql.Timestamp.valueOf(local),
      zoned,
      Array[Byte](1, 2, 3),
      uuid,
      otherUuid,
    )
    val nulls = new Array[AnyRef](columns.length)
    val source = stub(columns, Array(values, nulls, values))
    val rows =
      Dataset.fromSource(Jdbc.source(source.resultSet(), chunkRows = 2)).collect().toVector
    rows should have size 3
    val expectedKinds = Vector(
      ColumnKind.Bool,
      ColumnKind.Int32,
      ColumnKind.Int32,
      ColumnKind.Int32,
      ColumnKind.Int64,
      ColumnKind.Float32,
      ColumnKind.Float32,
      ColumnKind.Float64,
      ColumnKind.Utf8,
      ColumnKind.Utf8,
      ColumnKind.Utf8,
      ColumnKind.Utf8,
      ColumnKind.Utf8,
      ColumnKind.Decimal(10, 2),
      ColumnKind.Date,
      ColumnKind.Time,
      ColumnKind.Timestamp,
      ColumnKind.Timestamp,
      ColumnKind.Binary,
      ColumnKind.Uuid,
      ColumnKind.Uuid,
    )
    val first = rows.headOption.getOrElse(fail("expected rows"))
    first.fields.map(_.kind) shouldBe expectedKinds
    first.cells shouldBe Vector(
      Cell.Bool(true),
      Cell.Int32(7),
      Cell.Int32(32000),
      Cell.Int32(123456),
      Cell.Int64(9_000_000_000L),
      Cell.Float32(1.5f),
      Cell.Float32(2.25f),
      Cell.Float64(3.125d),
      Cell.Utf8("hello"),
      Cell.Utf8("C"),
      Cell.Utf8("long"),
      Cell.Utf8("nv"),
      Cell.Utf8("N"),
      Cell.Decimal(10, 2, 12345L),
      Cell.Date(LocalDate.of(2024, 2, 29).toEpochDay.toInt),
      Cell.Time(LocalTime.of(12, 34, 56).toNanoOfDay / 1000L),
      Cell.Timestamp(micros(local.toInstant(ZoneOffset.UTC))),
      Cell.Timestamp(micros(zoned.toInstant)),
      Cell.Binary(BinaryBytes(Array[Byte](1, 2, 3))),
      Cell.Uuid(uuid.getMostSignificantBits, uuid.getLeastSignificantBits),
      Cell.Uuid(otherUuid.getMostSignificantBits, otherUuid.getLeastSignificantBits),
    )
    val second = rows.lift(1).getOrElse(fail("expected second row"))
    second.cells.forall(_ == Cell.Null) shouldBe true
    val third = rows.lift(2).getOrElse(fail("expected third row"))
    third.cells shouldBe first.cells
    source.nextCalls shouldBe 4
    source.closes shouldBe 1
  }

  test("alternate JDBC type codes map to the same kinds") {
    val uuid = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
    val source = stub(
      Array(
        column("bit", Types.BIT, "BIT"),
        column("numeric", Types.NUMERIC, "NUMERIC", 5, 2),
        column("binary", Types.BINARY, "BINARY"),
        column("longvarbinary", Types.LONGVARBINARY, "LONGVARBINARY"),
        column("longnvarchar", Types.LONGNVARCHAR, "LONGNVARCHAR"),
        column("uuidText", Types.OTHER, "UUID"),
      ),
      Array(
        Array[AnyRef](
          Boolean.box(true),
          new BigDecimal("12.30"),
          Array[Byte](4, 5),
          Array[Byte](6),
          "wide",
          uuid.toString,
        ),
      ),
    )
    val rows =
      Dataset.fromSource(Jdbc.source(source.resultSet(), chunkRows = 2)).collect().toVector
    val first = rows.headOption.getOrElse(fail("expected a row"))
    first.fields.map(_.kind) shouldBe Vector(
      ColumnKind.Bool,
      ColumnKind.Decimal(5, 2),
      ColumnKind.Binary,
      ColumnKind.Binary,
      ColumnKind.Utf8,
      ColumnKind.Uuid,
    )
    first.cells shouldBe Vector(
      Cell.Bool(true),
      Cell.Decimal(5, 2, 1230L),
      Cell.Binary(BinaryBytes(Array[Byte](4, 5))),
      Cell.Binary(BinaryBytes(Array[Byte](6))),
      Cell.Utf8("wide"),
      Cell.Uuid(uuid.getMostSignificantBits, uuid.getLeastSignificantBits),
    )
    source.closes shouldBe 1
  }

  test("temporal values do not shift under a non-UTC JVM default timezone") {
    val previous = java.util.TimeZone.getDefault
    java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("America/Los_Angeles"))
    try
      val instant = Instant.parse("2024-06-01T12:00:00Z")
      val civil = LocalDateTime.of(2024, 6, 1, 12, 0, 0)
      val zoned = OffsetDateTime.of(2024, 6, 1, 12, 0, 0, 0, ZoneOffset.ofHours(2))
      val day = LocalDate.of(2024, 6, 1)
      val time = LocalTime.of(12, 34, 56)
      val source = stub(
        Array(
          column("tsCivil", Types.TIMESTAMP, "TIMESTAMP"),
          column("tsLocal", Types.TIMESTAMP, "TIMESTAMP"),
          column("tszInstant", Types.TIMESTAMP_WITH_TIMEZONE, "TIMESTAMP_WITH_TIMEZONE"),
          column("tszOffset", Types.TIMESTAMP_WITH_TIMEZONE, "TIMESTAMP_WITH_TIMEZONE"),
          column("dayValueOf", Types.DATE, "DATE"),
          column("dayLocal", Types.DATE, "DATE"),
          column("timeValueOf", Types.TIME, "TIME"),
          column("timeLocal", Types.TIME, "TIME"),
        ),
        Array(
          Array[AnyRef](
            java.sql.Timestamp.valueOf(civil),
            civil,
            java.sql.Timestamp.from(instant),
            zoned,
            java.sql.Date.valueOf(day),
            day,
            java.sql.Time.valueOf(time),
            time,
          ),
        ),
      )
      val rows =
        Dataset.fromSource(Jdbc.source(source.resultSet(), chunkRows = 2)).collect().toVector
      val first = rows.headOption.getOrElse(fail("expected a row"))
      first.cells shouldBe Vector(
        Cell.Timestamp(micros(civil.toInstant(ZoneOffset.UTC))),
        Cell.Timestamp(micros(civil.toInstant(ZoneOffset.UTC))),
        Cell.Timestamp(micros(instant)),
        Cell.Timestamp(micros(zoned.toInstant)),
        Cell.Date(day.toEpochDay.toInt),
        Cell.Date(day.toEpochDay.toInt),
        Cell.Time(time.toNanoOfDay / 1000L),
        Cell.Time(time.toNanoOfDay / 1000L),
      )
      source.closes shouldBe 1
    finally java.util.TimeZone.setDefault(previous)
  }

  test("SQL reads a JDBC source, projects only the named column, and stops at the limit") {
    val source = stub(
      Array(
        column("id", Types.INTEGER, "INTEGER"),
        column("name", Types.VARCHAR, "VARCHAR"),
        column("extra", Types.INTEGER, "INTEGER"),
      ),
      Array.tabulate(6) { row =>
        Array[AnyRef](
          Integer.valueOf(row),
          s"n$row",
          Integer.valueOf(100 + row),
        )
      },
    )
    val result = Sql.run(
      "select name from t limit 3",
      Map("t" -> Dataset.fromSource(Jdbc.source(source.resultSet()))),
    )
    result match
      case QueryResult.Rows(rows) =>
        rows.collect().toVector.map(_.cells) shouldBe Vector(
          Vector(Cell.Utf8("n0")),
          Vector(Cell.Utf8("n1")),
          Vector(Cell.Utf8("n2")),
        )
      case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
      case QueryResult.Value(None, _) => fail("expected a scalar value")
    source.columnReads(0) shouldBe 0
    source.columnReads(2) shouldBe 0
    source.columnReads(1) shouldBe 3
    source.nextCalls shouldBe 3
    source.closes shouldBe 1
  }

  test("a direct scan projects columns and reads only projected cells") {
    val source = stub(
      Array(
        column("a", Types.INTEGER, "INTEGER"),
        column("b", Types.VARCHAR, "VARCHAR"),
        column("c", Types.INTEGER, "INTEGER"),
      ),
      Array.tabulate(4) { row =>
        Array[AnyRef](
          Integer.valueOf(row),
          s"v$row",
          Integer.valueOf(10 + row),
        )
      },
    )
    val cursor = Jdbc.source(source.resultSet(), chunkRows = 2).scan(Some(Seq("b")), None)
    val batches = cursor.toVector
    batches should have size 2
    batches.foreach(batch => batch.fields.map(_.name) shouldBe Vector("b"))
    val values = batches.flatMap { batch =>
      (0 until batch.rowCount).map(index => batch.strings(0)(index))
    }
    values shouldBe Vector("v0", "v1", "v2", "v3")
    source.columnReads(0) shouldBe 0
    source.columnReads(1) shouldBe 4
    source.columnReads(2) shouldBe 0
    source.closes shouldBe 1
  }

  test("limit stops pulling rows and never reads past it") {
    val source = stub(
      Array(column("id", Types.INTEGER, "INTEGER")),
      Array.tabulate(10)(row => Array[AnyRef](Integer.valueOf(row))),
    )
    val cursor = Jdbc.source(source.resultSet(), chunkRows = 2).scan(None, Some(5))
    val rows = cursor.toVector.flatMap { batch =>
      (0 until batch.rowCount).map(index => batch.ints(0)(index))
    }
    rows shouldBe Vector(0, 1, 2, 3, 4)
    source.nextCalls shouldBe 5
    source.closes shouldBe 1

    val empty = stub(
      Array(column("id", Types.INTEGER, "INTEGER")),
      Array.tabulate(3)(row => Array[AnyRef](Integer.valueOf(row))),
    )
    val zero = Jdbc.source(empty.resultSet(), chunkRows = 2).scan(None, Some(0))
    zero.hasNext shouldBe false
    empty.nextCalls shouldBe 0
    empty.closes shouldBe 1
  }

  test("the result set closes on completion, early stop, and error") {
    val complete = stub(
      Array(column("id", Types.INTEGER, "INTEGER")),
      Array.tabulate(5)(row => Array[AnyRef](Integer.valueOf(row))),
    )
    Dataset.fromSource(Jdbc.source(complete.resultSet(), chunkRows = 2)).collect().size shouldBe 5
    complete.closes shouldBe 1

    val early = stub(
      Array(column("id", Types.INTEGER, "INTEGER")),
      Array.tabulate(10)(row => Array[AnyRef](Integer.valueOf(row))),
    )
    val cursor = Jdbc.source(early.resultSet(), chunkRows = 2).scan(None, None)
    val first = cursor.next()
    first.rowCount shouldBe 2
    early.nextCalls shouldBe 2
    cursor.close()
    early.closes shouldBe 1
    cursor.close()
    early.closes shouldBe 1

    val taken = stub(
      Array(column("id", Types.INTEGER, "INTEGER")),
      Array.tabulate(10)(row => Array[AnyRef](Integer.valueOf(row))),
    )
    Dataset.fromSource(Jdbc.source(taken.resultSet(), chunkRows = 2)).take(3) should have size 3
    taken.nextCalls shouldBe 3
    taken.closes shouldBe 1

    val broken = stub(
      Array(column("id", Types.INTEGER, "INTEGER")),
      Array.tabulate(5)(row => Array[AnyRef](Integer.valueOf(row))),
    )
    broken.failAtNext = 1
    intercept[SQLException] {
      Dataset.fromSource(Jdbc.source(broken.resultSet(), chunkRows = 2)).collect()
    }
    broken.nextCalls shouldBe 2
    broken.closes shouldBe 1

    val badDecimal = stub(
      Array(column("amount", Types.DECIMAL, "DECIMAL", 10, 2)),
      Array(Array[AnyRef](new BigDecimal("1.234"))),
    )
    val failure = intercept[ScarletUserFailure] {
      Dataset.fromSource(Jdbc.source(badDecimal.resultSet(), chunkRows = 2)).collect()
    }
    failure.getMessage should include("amount")
    badDecimal.closes shouldBe 1
  }

  test("unsupported types and invalid schemas are refused with the column named") {
    val blob = stub(
      Array(column("payload", Types.BLOB, "BLOB")),
      Array(Array[AnyRef](Array[Byte](1))),
    )
    val blobFailure = intercept[ScarletUnsupportedFailure] {
      Jdbc.source(blob.resultSet())
    }
    blobFailure.getMessage should include("payload")
    blobFailure.getMessage should include("BLOB")
    blob.closes shouldBe 1

    val wideDecimal = stub(
      Array(column("amount", Types.DECIMAL, "DECIMAL", 19, 2)),
      Array(Array[AnyRef](new BigDecimal("1.00"))),
    )
    val decimalFailure = intercept[ScarletUnsupportedFailure] {
      Jdbc.source(wideDecimal.resultSet())
    }
    decimalFailure.getMessage should include("amount")
    decimalFailure.getMessage should include("DECIMAL")
    wideDecimal.closes shouldBe 1

    val duplicate = stub(
      Array(
        column("a", Types.INTEGER, "INTEGER"),
        column("a", Types.VARCHAR, "VARCHAR"),
      ),
      Array(Array[AnyRef](Integer.valueOf(1), "x")),
    )
    val duplicateFailure = intercept[ScarletUserFailure] {
      Jdbc.source(duplicate.resultSet())
    }
    duplicateFailure.getMessage should include("duplicate")
    duplicateFailure.getMessage should include("a")
    duplicate.closes shouldBe 1

    val other = stub(
      Array(column("tag", Types.OTHER, "OTHER")),
      Array(Array[AnyRef]("not-a-uuid")),
    )
    val otherFailure = intercept[ScarletUnsupportedFailure] {
      Dataset.fromSource(Jdbc.source(other.resultSet(), chunkRows = 2)).collect()
    }
    otherFailure.getMessage should include("tag")
    otherFailure.getMessage should include("OTHER")
    other.closes shouldBe 1
  }

  test("invalid projection, limit, and a second scan close or refuse cleanly") {
    val source = stub(
      Array(column("a", Types.INTEGER, "INTEGER")),
      Array.tabulate(3)(row => Array[AnyRef](Integer.valueOf(row))),
    )
    val negative = Jdbc.source(source.resultSet(), chunkRows = 2)
    intercept[ScarletUserFailure] {
      negative.scan(None, Some(-1L))
    }
    source.closes shouldBe 1

    val unknown = stub(
      Array(column("a", Types.INTEGER, "INTEGER")),
      Array(Array[AnyRef](Integer.valueOf(1))),
    )
    val missing = Jdbc.source(unknown.resultSet(), chunkRows = 2)
    intercept[IllegalArgumentException] {
      missing.scan(Some(Seq("nope")), None)
    }
    unknown.closes shouldBe 1

    val once = stub(
      Array(column("a", Types.INTEGER, "INTEGER")),
      Array(Array[AnyRef](Integer.valueOf(1))),
    )
    val single = Jdbc.source(once.resultSet(), chunkRows = 2)
    single.scan(None, None).close()
    val failure = intercept[ScarletUserFailure] {
      single.scan(None, None)
    }
    failure.getMessage should include("scanned only once")
  }

  test("Java JDBC adapter: full type round-trip and nulls") {
    JdbcAdapterTest.fullTypeRoundTripAndNulls()
  }

  test("Java JDBC adapter: projection and limit") {
    JdbcAdapterTest.projectionAndLimit()
  }

  test("Java JDBC adapter: direct read projection and limit") {
    JdbcAdapterTest.directReadProjectionAndLimit()
  }

  test("Java JDBC adapter: close on completion, early stop, and error") {
    JdbcAdapterTest.closesOnCompletionEarlyStopAndError()
  }

  test("Java JDBC adapter: unsupported type refused") {
    JdbcAdapterTest.unsupportedTypeRefused()
  }

  test("Java JDBC adapter: temporal values do not shift under a non-UTC timezone") {
    JdbcAdapterTest.timezoneIndependentTemporal()
  }
