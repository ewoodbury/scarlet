package com.ewoodbury.scarlet.io

import java.io.{ByteArrayOutputStream, File}
import java.sql.DriverManager
import java.time.{LocalDate, LocalTime}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{BinaryBytes, Cell}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Assignment 1144: Scarlet-written NDJSON read by DuckDB's `read_json` for every supported type —
 * ints, doubles and floats (including -0.0), booleans, strings with quotes, newlines, tabs and
 * non-ASCII, decimals, dates, timestamps, times, base64 binaries, and UUIDs — with a NULL row.
 * Every value matches the source data; non-finite doubles are refused by the writer.
 */
class TestNdjsonWriterDuckDbRoundtrip1144
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val table = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("i32", Array(1, -2, 0), Array(true, true, false)),
      WideInput.nullableLongs("i64", Array(1L, Long.MinValue, 0L), Array(true, true, false)),
      WideInput.nullableDoubles("f64", Array(1.5, -0.0, 0.0), Array(true, true, false)),
      WideInput.nullableFloats("f32", Array(0.1f, -0.0f, 0.0f), Array(true, true, false)),
      WideInput.nullableBools("ok", Array(true, false, true), Array(true, true, false)),
      WideInput.nullableStrings(
        "txt",
        Array("a\"b", "line\nbreak\ttab", "héllo \uD83D\uDE00"),
        Array(true, true, false),
      ),
      WideInput.nullableDecimals("dec", 9, 2, Array(12345L, -1L, 0L), Array(true, true, false)),
      WideInput.nullableDates("day", Array(19782, 0, 0), Array(true, true, false)),
      WideInput.nullableTimestamps(
        "moment",
        Array(1709251200000000L, -500000L, 0L),
        Array(true, true, false),
      ),
      WideInput
        .nullableTimes("clock", Array(3723500000L, 86399999999L, 0L), Array(true, true, false)),
      WideInput.nullableBinaries(
        "bin",
        Array(
          BinaryBytes(Array[Byte](1, 2, 3)),
          BinaryBytes.empty,
          BinaryBytes(Array[Byte](-1, 0)),
        ),
        Array(true, true, false),
      ),
      WideInput.nullableUuids(
        "u",
        Array(4587021105039361736L, 0L, 0L),
        Array(-7102427119630918290L, 0L, 0L),
        Array(true, true, false),
      ),
    ),
    1,
  )

  "DuckDB read_json" should "read every Scarlet-written type back as the source value" in {
    val file = File.createTempFile("ndjson1144", ".json")
    try
      NdjsonWriter.write(table, file.toPath)
      duck(file) shouldBe table.collect().map(_.cells).toVector
    finally file.delete()
  }

  it should "refuse non-finite doubles" in {
    val bad = DatasetPlans.ofColumns(Vector(WideInput.doubles("f64", Array(Double.NaN))), 1)
    val thrown = the[IllegalArgumentException] thrownBy
      NdjsonWriter.write(bad, new ByteArrayOutputStream())
    thrown.getMessage should include("has no JSON form")
  }

  private def duck(file: File): Vector[Vector[Cell]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val rs = connection
        .createStatement()
        .executeQuery(
          s"select * from read_json('${file.getAbsolutePath}', columns={" +
            "'i32':'INTEGER','i64':'BIGINT','f64':'DOUBLE','f32':'FLOAT','ok':'BOOLEAN'," +
            "'txt':'VARCHAR','dec':'DECIMAL(9,2)','day':'DATE','moment':'TIMESTAMP'," +
            "'clock':'TIME','bin':'BLOB','u':'UUID'}, auto_detect=false)",
        )
      try
        def cellAt(index: Int): Cell =
          val value = rs.getObject(index + 1)
          if value == null then Cell.Null
          else
            index match
              case 0 => Cell.Int32(rs.getInt(1))
              case 1 => Cell.Int64(rs.getLong(2))
              case 2 => Cell.Float64(rs.getDouble(3))
              case 3 => Cell.Float32(rs.getFloat(4))
              case 4 => Cell.Bool(rs.getBoolean(5))
              case 5 => Cell.Utf8(rs.getString(6))
              case 6 =>
                value match
                  case decimal: java.math.BigDecimal =>
                    Cell.Decimal(
                      9,
                      2,
                      (BigDecimal(decimal.toString) * BigDecimal(100)).toBigInt.toLong,
                    )
                  case other => fail(s"unexpected decimal type ${other.getClass}")
              case 7 =>
                value match
                  case date: LocalDate => Cell.Date(date.toEpochDay.toInt)
                  case other => fail(s"unexpected date type ${other.getClass}")
              case 8 =>
                value match
                  case moment: java.sql.Timestamp =>
                    Cell.Timestamp(moment.getTime * 1000L + moment.getNanos % 1000000)
                  case other => fail(s"unexpected timestamp type ${other.getClass}")
              case 9 =>
                value match
                  case clock: LocalTime => Cell.Time(clock.toNanoOfDay / 1000)
                  case other => fail(s"unexpected time type ${other.getClass}")
              case 10 =>
                Cell.Binary(BinaryBytes(java.util.Base64.getDecoder.decode(rs.getString(11))))
              case 11 =>
                value match
                  case uuid: java.util.UUID =>
                    Cell.Uuid(uuid.getMostSignificantBits, uuid.getLeastSignificantBits)
                  case other => fail(s"unexpected uuid type ${other.getClass}")
              case other => fail(s"unexpected column $other")
        def loop(): Vector[Vector[Cell]] =
          if rs.next() then Vector.tabulate(12)(cellAt) +: loop()
          else Vector.empty
        loop()
      finally rs.close()
    finally connection.close()
