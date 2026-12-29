package com.ewoodbury.scarlet.io

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*

/**
 * Assignment 996: CSV typed conversion of temporal, UUID and binary fields, pinned against DuckDB
 * `read_csv` (all-`Utf8` output compared as text). Valid values around leap dates, pre-epoch
 * dates, the day and second boundaries, space and `T` separators, fraction widths and case-only
 * UUID differences agree with DuckDB. Invalid values are refused by name, which the assignment
 * allows: DuckDB echoes invalid dates and times back as strings instead of failing. A quoted empty
 * BINARY is the empty byte array (the canonical base64 of no bytes, quoted so it stays distinct
 * from null), and a BINARY field in an unprojected column is not converted.
 */
final class TestCsvTypedFieldConversion996 extends AnyFlatSpec with Matchers:

  private val schema = Vector(
    ColumnField("d", ColumnKind.Date),
    ColumnField("ts", ColumnKind.Timestamp),
    ColumnField("tm", ColumnKind.Time),
    ColumnField("u", ColumnKind.Uuid),
    ColumnField("b", ColumnKind.Binary),
  )

  private def bytes(text: String): Array[Byte] = text.getBytes(StandardCharsets.UTF_8)

  private def read(csv: String, projection: Option[Vector[String]] = None): List[Vector[Cell]] =
    CsvReader
      .readWithBuffer(
        new ByteArrayInputStream(bytes(csv)),
        schema,
        1,
        ',',
        true,
        projection,
        65536,
      )
      .collect()
      .map(_.cells)
      .toList

  private def readOk(csv: String): List[Vector[Cell]] =
    val rows = read(csv)
    rows should have length 1
    rows

  private def refused(csv: String, message: String): Unit =
    val thrown = intercept[IllegalArgumentException](read(csv))
    thrown.getMessage should include(message)

  private def bin(b64: String): Cell =
    Cell.Binary(BinaryBytes(java.util.Base64.getDecoder.decode(b64)))

  private def row(d: Int, ts: Long, tm: Long, hi: Long, lo: Long, b64: String): Vector[Cell] =
    Vector(Cell.Date(d), Cell.Timestamp(ts), Cell.Time(tm), Cell.Uuid(hi, lo), bin(b64))

  private val uuid = (4587021105039361736L, -7102427119630918290L)

  "a leap date with a fraction" should "match DuckDB" in {
    readOk(
      "d,ts,tm,u,b\n2024-02-29,2024-02-29T23:59:58.5,23:59:59.999999,3fa85f64-5717-46c8-9d6f-1c2a3b4c5d6e,AAEC\n",
    ) shouldBe List(row(19782, 1709251198500000L, 86399999999L, uuid._1, uuid._2, "AAEC"))
  }

  "a pre-epoch date and a one-microsecond time" should "match DuckDB" in {
    readOk(
      "d,ts,tm,u,b\n1969-12-31,1969-12-31T23:59:59.5,00:00:00.000001,3FA85F64-5717-46C8-9D6F-1C2A3B4C5D6E,AA==\n",
    ) shouldBe List(row(-1, -500000L, 1L, uuid._1, uuid._2, "AA=="))
  }

  "a space separator and a two-digit fraction" should "match DuckDB" in {
    readOk(
      "d,ts,tm,u,b\n2024-01-15,2024-01-15 06:00:00,06:00:00,3fa85f64-5717-46c8-9d6f-1c2a3b4c5d6e,AQ==\n",
    ) shouldBe List(row(19737, 1705298400000000L, 21600000000L, uuid._1, uuid._2, "AQ=="))
  }

  "base64 lengths 1, 2 and 3 with padding" should "match DuckDB" in {
    readOk(
      "d,ts,tm,u,b\n2024-01-01,2024-01-01T00:00:00,00:00:00,3fa85f64-5717-46c8-9d6f-1c2a3b4c5d6e,QQ==\n",
    ) shouldBe List(row(19723, 1704067200000000L, 0L, uuid._1, uuid._2, "QQ=="))
    readOk(
      "d,ts,tm,u,b\n2024-01-01,2024-01-01T00:00:00,00:00:00,3fa85f64-5717-46c8-9d6f-1c2a3b4c5d6e,Qg==\n",
    ) shouldBe List(row(19723, 1704067200000000L, 0L, uuid._1, uuid._2, "Qg=="))
    readOk(
      "d,ts,tm,u,b\n2024-01-01,2024-01-01T00:00:00,00:00:00,3fa85f64-5717-46c8-9d6f-1c2a3b4c5d6e,QWI=\n",
    ) shouldBe List(row(19723, 1704067200000000L, 0L, uuid._1, uuid._2, "QWI="))
  }

  "an invalid date" should "be refused by name" in {
    refused(
      "d,ts,tm,u,b\n2023-02-29,2024-01-01T00:00:00,00:00:00,3fa85f64-5717-46c8-9d6f-1c2a3b4c5d6e,AA==\n",
      "column d: '2023-02-29': not a DATE, expected YYYY-MM-DD",
    )
  }

  "an out-of-range time" should "be refused by name" in {
    refused(
      "d,ts,tm,u,b\n2024-01-01,2024-01-01T00:00:00,24:00:00,3fa85f64-5717-46c8-9d6f-1c2a3b4c5d6e,AA==\n",
      "column tm: '24:00:00': not a TIME, expected HH:MM:SS[.ffffff]",
    )
  }

  "a malformed UUID" should "be refused by name" in {
    refused(
      "d,ts,tm,u,b\n2024-01-01,2024-01-01T00:00:00,00:00:00,not-a-uuid,AA==\n",
      "column u: 'not-a-uuid': 'not-a-uuid' is not a canonical UUID text",
    )
  }

  "a UUID without dashes" should "be refused by name" in {
    refused(
      "d,ts,tm,u,b\n2024-01-01,2024-01-01T00:00:00,00:00:00,3fa85f64571746c89d6f1c2a3b4c5d6e,AA==\n",
      "column u: '3fa85f64571746c89d6f1c2a3b4c5d6e': '3fa85f64571746c89d6f1c2a3b4c5d6e' is not a canonical UUID text",
    )
  }

  "a quoted empty BINARY field" should "be the empty byte array, not null" in {
    readOk(
      "d,ts,tm,u,b\n2024-01-01,2024-01-01T00:00:00,00:00:00,3fa85f64-5717-46c8-9d6f-1c2a3b4c5d6e,\"\"\n",
    ) shouldBe List(row(19723, 1704067200000000L, 0L, uuid._1, uuid._2, ""))
  }

  "an unquoted empty BINARY field" should "be null" in {
    readOk(
      "d,ts,tm,u,b\n2024-01-01,2024-01-01T00:00:00,00:00:00,3fa85f64-5717-46c8-9d6f-1c2a3b4c5d6e,\n",
    ) shouldBe List(
      Vector(
        Cell.Date(19723),
        Cell.Timestamp(1704067200000000L),
        Cell.Time(0L),
        Cell.Uuid(uuid._1, uuid._2),
        Cell.Null,
      ),
    )
  }

  "base64 with bad padding" should "be refused by name" in {
    refused(
      "d,ts,tm,u,b\n2024-01-01,2024-01-01T00:00:00,00:00:00,3fa85f64-5717-46c8-9d6f-1c2a3b4c5d6e,Q===\n",
      "column b: 'Q==='",
    )
  }

  "base64 with non-zero leftover bits" should "be refused by name" in {
    refused(
      "d,ts,tm,u,b\n2024-01-01,2024-01-01T00:00:00,00:00:00,3fa85f64-5717-46c8-9d6f-1c2a3b4c5d6e,QR==\n",
      "column b: 'QR==': base64 last unit has nonzero padding bits",
    )
  }

  "unpadded base64" should "be refused by name" in {
    refused(
      "d,ts,tm,u,b\n2024-01-01,2024-01-01T00:00:00,00:00:00,3fa85f64-5717-46c8-9d6f-1c2a3b4c5d6e,QQ\n",
      "column b: 'QQ'",
    )
  }

  "a fraction with seven digits" should "be refused by name" in {
    refused(
      "d,ts,tm,u,b\n2024-01-01,2024-01-01T00:00:00.1234567,00:00:00,3fa85f64-5717-46c8-9d6f-1c2a3b4c5d6e,AA==\n",
      "column ts: '2024-01-01T00:00:00.1234567'",
    )
  }

  "a BINARY field in an unprojected column" should "not be converted" in {
    read(
      "d,ts,tm,u,b\n2024-01-01,2024-01-01T00:00:00,00:00:00,3fa85f64-5717-46c8-9d6f-1c2a3b4c5d6e,QQ\n",
      Some(Vector("d")),
    ) shouldBe List(Vector(Cell.Date(19723)))
  }
