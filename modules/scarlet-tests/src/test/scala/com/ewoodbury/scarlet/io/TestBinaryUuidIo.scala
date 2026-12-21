package com.ewoodbury.scarlet.io

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}
import java.nio.charset.StandardCharsets

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * BINARY and UUID text through CSV and NDJSON with an explicit schema: standard base64 with
 * padding for Binary, canonical lower-case uuid text for UUID (upper-case hex accepted on read),
 * empty byte arrays distinct from null, and malformed text refused with line and column.
 */
class TestBinaryUuidIo extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("b", ColumnKind.Binary),
    ColumnField("u", ColumnKind.Uuid),
  )

  private val bytesA = BinaryBytes(Array[Byte](1, 2, 3))
  private val bytesB = BinaryBytes(Array[Byte](-1, 0))
  private val emptyBytes = BinaryBytes.empty
  private val uuid1 = "00000000-0000-0000-0000-000000000001"
  private val uuid2 = "ffffffff-ffff-ffff-ffff-ffffffffffff"
  private val u1 = UuidRule.parse(uuid1)
  private val u2 = UuidRule.parse(uuid2)

  private val table = DistCollection.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4)),
      WideInput.nullableBinaries(
        "b",
        Array(bytesA, emptyBytes, emptyBytes, bytesB),
        Array(true, true, false, true),
      ),
      WideInput.nullableUuids(
        "u",
        Array(u1._1, u2._1, 0L, u1._1),
        Array(u1._2, u2._2, 0L, u1._2),
        Array(true, true, false, true),
      ),
    ),
    1,
  )

  private val expected = Vector(
    Vector(Cell.Int32(1), Cell.Binary(bytesA), Cell.Uuid(u1._1, u1._2)),
    Vector(Cell.Int32(2), Cell.Binary(emptyBytes), Cell.Uuid(u2._1, u2._2)),
    Vector(Cell.Int32(3), Cell.Null, Cell.Null),
    Vector(Cell.Int32(4), Cell.Binary(bytesB), Cell.Uuid(u1._1, u1._2)),
  )

  "CSV" should "round-trip base64 and canonical uuid text with nulls and the empty array" in {
    val out = new ByteArrayOutputStream
    CsvWriter.write(table, out, ',', includeHeader = true)
    val text = out.toString(StandardCharsets.UTF_8)
    text shouldBe
      "id,b,u\n" +
      s"1,AQID,$uuid1\n" +
      s"2,\"\",$uuid2\n" +
      "3,,\n" +
      s"4,/wA=,$uuid1\n"
    val read = CsvReader
      .read(new ByteArrayInputStream(out.toByteArray), schema, 1, ',', true, None)
      .collect()
      .map(_.cells)
      .toVector
    read shouldBe expected
  }

  it should "accept upper-case uuid hex on read and write lower case" in {
    val input =
      "id,b,u\n1,AQIA,123E4567-E89B-12D3-A456-426614174000\n"
    val read = CsvReader
      .read(
        new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8)),
        schema,
        1,
        ',',
        true,
        None,
      )
      .collect()
      .map(_.cells)
      .toVector
    val u = UuidRule.parse("123e4567-e89b-12d3-a456-426614174000")
    read shouldBe Vector(
      Vector(
        Cell.Int32(1),
        Cell.Binary(BinaryBytes(Array[Byte](1, 2, 0))),
        Cell.Uuid(u._1, u._2),
      ),
    )
    val back = DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(1)),
        WideInput.binaries("b", Array(BinaryBytes(Array[Byte](1, 2, 0)))),
        WideInput.uuids("u", Array(u._1), Array(u._2)),
      ),
      1,
    )
    val out = new ByteArrayOutputStream
    CsvWriter.write(back, out, ',', includeHeader = false)
    out.toString(StandardCharsets.UTF_8) shouldBe
      "1,AQIA,123e4567-e89b-12d3-a456-426614174000\n"
  }

  it should "keep an unquoted empty binary field null" in {
    val input = "id,b,u\n2,,\n"
    val read = CsvReader
      .read(
        new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8)),
        schema,
        1,
        ',',
        true,
        None,
      )
      .collect()
      .map(_.cells)
      .toVector
    read shouldBe Vector(Vector(Cell.Int32(2), Cell.Null, Cell.Null))
  }

  it should "refuse malformed base64 and uuid text with line and column" in {
    def readFailed(field: String, text: String, reason: String): Unit =
      val input = s"id,b,u\n1,$field,$text\n"
      val thrown = the[IllegalArgumentException] thrownBy {
        val _ = CsvReader
          .read(
            new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8)),
            schema,
            1,
            ',',
            true,
            None,
          )
          .collect()
      }
      thrown.getMessage should include("line 2")
      thrown.getMessage should include(reason)

    readFailed("AQI", uuid1, "multiple of four")
    readFailed("AQ!D", uuid1, "not a base64 character")
    readFailed("AB==", uuid1, "nonzero padding bits")
    readFailed("A===", uuid1, "not a base64 character")
    readFailed("AQID", "not-a-uuid", "not a canonical UUID text")
    readFailed("AQID", "1234", "not a canonical UUID text")
    readFailed("AQID", "123e4567-e89b-12d3-a456-42661417400g", "not a hex digit")
    val column = the[IllegalArgumentException] thrownBy {
      val _ = CsvReader
        .read(
          new ByteArrayInputStream(
            "id,b,u\n1,AQI,00000000-0000-0000-0000-000000000001\n".getBytes(StandardCharsets.UTF_8),
          ),
          schema,
          1,
          ',',
          true,
          None,
        )
        .collect()
    }
    column.getMessage should include("column b")
  }

  "NDJSON" should "round-trip base64 and canonical uuid strings with nulls and the empty array" in {
    val out = new ByteArrayOutputStream
    NdjsonWriter.write(table, out)
    val text = out.toString(StandardCharsets.UTF_8)
    text shouldBe
      s"""{"id":1,"b":"AQID","u":"$uuid1"}
         |{"id":2,"b":"","u":"$uuid2"}
         |{"id":3,"b":null,"u":null}
         |{"id":4,"b":"/wA=","u":"$uuid1"}
         |""".stripMargin
    val read = NdjsonReader
      .read(new ByteArrayInputStream(out.toByteArray), schema, 1, None)
      .collect()
      .map(_.cells)
      .toVector
    read shouldBe expected
  }

  it should "accept upper-case uuid hex on read and refuse malformed text with line and column" in {
    val input =
      """{"id":1,"b":"AQIA","u":"123E4567-E89B-12D3-A456-426614174000"}
        |""".stripMargin
    val read = NdjsonReader
      .read(
        new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8)),
        schema,
        1,
        None,
      )
      .collect()
      .map(_.cells)
      .toVector
    val u = UuidRule.parse("123e4567-e89b-12d3-a456-426614174000")
    read shouldBe Vector(
      Vector(
        Cell.Int32(1),
        Cell.Binary(BinaryBytes(Array[Byte](1, 2, 0))),
        Cell.Uuid(u._1, u._2),
      ),
    )

    val badBinary =
      """{"id":1,"b":"AQID","u":"00000000-0000-0000-0000-000000000001"}
        |{"id":2,"b":"AQI","u":"00000000-0000-0000-0000-000000000001"}
        |""".stripMargin
    val binaryFailure = the[IllegalArgumentException] thrownBy {
      val _ = NdjsonReader
        .read(
          new ByteArrayInputStream(badBinary.getBytes(StandardCharsets.UTF_8)),
          schema,
          1,
          None,
        )
        .collect()
    }
    binaryFailure.getMessage should include("line 2")
    binaryFailure.getMessage should include("column 'b'")
    binaryFailure.getMessage should include("multiple of four")

    val badUuid = """{"id":1,"b":"AQID","u":"bad"}
                     |""".stripMargin
    val uuidFailure = the[IllegalArgumentException] thrownBy {
      val _ = NdjsonReader
        .read(
          new ByteArrayInputStream(badUuid.getBytes(StandardCharsets.UTF_8)),
          schema,
          1,
          None,
        )
        .collect()
    }
    uuidFailure.getMessage should include("line 1")
    uuidFailure.getMessage should include("column 'u'")
    uuidFailure.getMessage should include("not a canonical UUID text")
  }

  "the readers" should "refuse a non-string JSON value and keep explicit-schema only behavior" in {
    val badJson = """{"id":1,"b":123,"u":null}
                    |""".stripMargin
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = NdjsonReader
        .read(
          new ByteArrayInputStream(badJson.getBytes(StandardCharsets.UTF_8)),
          schema,
          1,
          None,
        )
        .collect()
    }
    thrown.getMessage should include("column 'b'")
    thrown.getMessage should include("Binary")
  }

end TestBinaryUuidIo
