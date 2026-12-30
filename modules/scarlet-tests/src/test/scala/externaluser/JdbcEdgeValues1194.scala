package externaluser

import java.math.BigDecimal
import java.sql.{DriverManager, Types}
import java.time.*

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.io.Jdbc

/**
 * Assignment 1194: the JDBC reader over type edge values — Int32/Int64 minima and maxima, double
 * specials (NaN, infinities, -0.0, smallest subnormal, maximum), float specials, precision-18
 * decimals, long and multi-byte strings, and dates/timestamps far from the epoch. The same Java
 * values are bound into an in-memory DuckDB table and read back, so both engines see identical
 * input bits; every cell must match. DuckDB's SQL literal parser normalizes `-0.0` to `0.0`, so
 * values are bound with `PreparedStatement` on both sides instead of written as literals.
 */
final class JdbcEdgeValues1194 extends AnyFunSuite with Matchers:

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

  private def isNaN(cell: Cell): Boolean =
    cell match
      case Cell.Float64(v) => v.isNaN
      case Cell.Float32(v) => v.isNaN
      case _ => false

  private def shouldMatchNaNAndRest(actual: Vector[Cell], expected: Vector[Cell]): Unit =
    actual should have length expected.length
    // Cell float equality uses `==` on the value, so NaN never equals NaN; pin the two NaN
    // positions by index and compare every other cell directly.
    actual.zip(expected).foreach { case (got, want) =>
      if isNaN(want) then isNaN(got) shouldBe true
      else got shouldBe want
    }

  test("edge values read through the JDBC reader match DuckDB bound with the same values") {
    val longText = "ab" * 3000 + "héllo wörld — émoji 🎉"
    val columns = Array(
      column("i32min", Types.INTEGER, "INTEGER"),
      column("i32max", Types.INTEGER, "INTEGER"),
      column("i64min", Types.BIGINT, "BIGINT"),
      column("i64max", Types.BIGINT, "BIGINT"),
      column("dblNan", Types.DOUBLE, "DOUBLE"),
      column("dblInf", Types.DOUBLE, "DOUBLE"),
      column("dblNegInf", Types.DOUBLE, "DOUBLE"),
      column("dblNegZero", Types.DOUBLE, "DOUBLE"),
      column("dblSub", Types.DOUBLE, "DOUBLE"),
      column("dblMax", Types.DOUBLE, "DOUBLE"),
      column("fltNan", Types.FLOAT, "FLOAT"),
      column("fltNegZero", Types.FLOAT, "FLOAT"),
      column("dec18", Types.DECIMAL, "DECIMAL", 18, 4),
      column("dec18int", Types.DECIMAL, "DECIMAL", 18, 0),
      column("longTxt", Types.VARCHAR, "VARCHAR"),
      column("multi", Types.VARCHAR, "VARCHAR"),
      column("dayEarly", Types.DATE, "DATE"),
      column("dayLate", Types.DATE, "DATE"),
      column("tsEarly", Types.TIMESTAMP, "TIMESTAMP"),
      column("tsLate", Types.TIMESTAMP, "TIMESTAMP"),
    )
    val values = Array[AnyRef](
      Integer.valueOf(Integer.MIN_VALUE),
      Integer.valueOf(Integer.MAX_VALUE),
      java.lang.Long.valueOf(java.lang.Long.MIN_VALUE),
      java.lang.Long.valueOf(java.lang.Long.MAX_VALUE),
      java.lang.Double.valueOf(Double.NaN),
      java.lang.Double.valueOf(Double.PositiveInfinity),
      java.lang.Double.valueOf(Double.NegativeInfinity),
      java.lang.Double.valueOf(-0.0d),
      java.lang.Double.valueOf(5e-324d),
      java.lang.Double.valueOf(1.7976931348623157e308d),
      java.lang.Float.valueOf(Float.NaN),
      java.lang.Float.valueOf(-0.0f),
      new BigDecimal("99999999999999.9999"),
      new BigDecimal("999999999999999999"),
      longText,
      "héllo wörld — émoji 🎉",
      LocalDate.of(1900, 1, 1),
      LocalDate.of(2100, 1, 1),
      java.sql.Timestamp.valueOf(LocalDateTime.of(1969, 12, 31, 23, 59, 59)),
      java.sql.Timestamp.valueOf(LocalDateTime.of(2100, 6, 15, 12, 0, 0)),
    )
    val expected = Vector(
      Cell.Int32(Integer.MIN_VALUE),
      Cell.Int32(Integer.MAX_VALUE),
      Cell.Int64(java.lang.Long.MIN_VALUE),
      Cell.Int64(java.lang.Long.MAX_VALUE),
      Cell.Float64(Double.NaN),
      Cell.Float64(Double.PositiveInfinity),
      Cell.Float64(Double.NegativeInfinity),
      Cell.Float64(-0.0d),
      Cell.Float64(5e-324d),
      Cell.Float64(1.7976931348623157e308d),
      Cell.Float32(Float.NaN),
      Cell.Float32(-0.0f),
      Cell.Decimal(18, 4, 999999999999999999L),
      Cell.Decimal(18, 0, 999999999999999999L),
      Cell.Utf8(longText),
      Cell.Utf8("héllo wörld — émoji 🎉"),
      Cell.Date(LocalDate.of(1900, 1, 1).toEpochDay.toInt),
      Cell.Date(LocalDate.of(2100, 1, 1).toEpochDay.toInt),
      Cell.Timestamp(-1_000_000L),
      Cell.Timestamp(4_116_744_000_000_000L),
    )
    val stub = new JdbcTestSupport.Stub(columns, Array(values))
    val scarletRows =
      Dataset.fromSource(Jdbc.source(stub.resultSet(), chunkRows = 2)).collect().toVector
    scarletRows should have size 1
    val first = scarletRows.headOption.getOrElse(fail("expected one row"))
    first.fields.map(_.kind) shouldBe Vector(
      ColumnKind.Int32,
      ColumnKind.Int32,
      ColumnKind.Int64,
      ColumnKind.Int64,
      ColumnKind.Float64,
      ColumnKind.Float64,
      ColumnKind.Float64,
      ColumnKind.Float64,
      ColumnKind.Float64,
      ColumnKind.Float64,
      ColumnKind.Float32,
      ColumnKind.Float32,
      ColumnKind.Decimal(18, 4),
      ColumnKind.Decimal(18, 0),
      ColumnKind.Utf8,
      ColumnKind.Utf8,
      ColumnKind.Date,
      ColumnKind.Date,
      ColumnKind.Timestamp,
      ColumnKind.Timestamp,
    )
    shouldMatchNaNAndRest(first.cells, expected)

    val _ = Class.forName("org.duckdb.DuckDBDriver")
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val _ = statement.execute(
          "create table t(i32min integer, i32max integer, i64min bigint, i64max bigint, " +
            "dblNan double, dblInf double, dblNegInf double, dblNegZero double, dblSub double, " +
            "dblMax double, fltNan float, fltNegZero float, dec18 decimal(18,4), " +
            "dec18int decimal(18,0), longTxt varchar, multi varchar, dayEarly date, " +
            "dayLate date, tsEarly timestamp, tsLate timestamp)",
        )
      finally statement.close()
      val insert = connection.prepareStatement(
        "insert into t values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
      )
      try
        values.indices.foreach { i =>
          val value = values(i)
          value match
            case v: Integer => insert.setObject(i + 1, v)
            case v: java.lang.Long => insert.setObject(i + 1, v)
            case v: java.lang.Double => insert.setObject(i + 1, v)
            case v: java.lang.Float => insert.setObject(i + 1, v)
            case v: BigDecimal => insert.setObject(i + 1, v)
            case v: String => insert.setObject(i + 1, v)
            case v: LocalDate => insert.setObject(i + 1, v)
            case v: java.sql.Timestamp => insert.setObject(i + 1, v)
            case _ => fail(s"unexpected value type at $i")
        }
        val _ = insert.executeUpdate()
      finally insert.close()
      val select = connection.createStatement()
      try
        val results = select.executeQuery("select * from t")
        try
          val _ = results.next()
          val duckCells = (1 to results.getMetaData.getColumnCount).toVector.map { i =>
            results.getObject(i) match
              case v: Integer => Cell.Int32(v.intValue)
              case v: java.lang.Long => Cell.Int64(v.longValue)
              case v: java.lang.Double => Cell.Float64(v.doubleValue)
              case v: java.lang.Float => Cell.Float32(v.floatValue)
              case v: BigDecimal => Cell.Decimal(18, v.scale, v.unscaledValue.longValueExact)
              case v: String => Cell.Utf8(v)
              case v: LocalDate => Cell.Date(v.toEpochDay.toInt)
              case v: java.sql.Timestamp => Cell.Timestamp(v.getTime * 1000L)
              case other => fail(s"unexpected DuckDB type for column $i: ${other.getClass}")
          }
          shouldMatchNaNAndRest(duckCells, expected)
        finally results.close()
      finally select.close()
    finally connection.close()
  }
