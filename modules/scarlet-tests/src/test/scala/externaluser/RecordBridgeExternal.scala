package externaluser

import java.time.LocalDateTime
import java.util.concurrent.CancellationException

import org.scalatest.funsuite.AnyFunSuite

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{
  CancellationToken,
  QueryOptions,
  ScarletUnsupportedFailure,
  ScarletUserFailure,
}
import com.ewoodbury.scarlet.sql.Sql

/**
 * Case-class bridge tests from outside `com.ewoodbury.scarlet`, plus the Java record consumer in
 * [[RecordBridgeTest]].
 */
class TestExternalUserRecordBridge extends AnyFunSuite:

  test("Java records round-trip through SQL") {
    RecordBridgeTest.roundTrip()
  }

  test("Java record mismatches name the field") {
    RecordBridgeTest.mismatches()
  }

  test("Java records refuse a non-record, an unmapped type, and a bad value") {
    RecordBridgeTest.refused()
  }

  test("an empty Java table keeps its schema and mixed scales align") {
    RecordBridgeTest.emptyAndScales()
  }

  test("a case class round-trips through SQL, including Option and bytes") {
    val rows = List(BridgeSamples.present, BridgeSamples.absent)
    val sql =
      "select payload, boxed, token, clock, instant, local, day, amount, price, nickname, " +
        "name, active, ratio, score, qty, id from people"
    val back = Sql
      .run(sql, Map("people" -> Dataset.fromRecords(rows)))
      .as[BridgeSamples.Person]
    back match
      case first :: second :: Nil =>
        same(BridgeSamples.present, first)
        same(BridgeSamples.absent, second)
      case _ => fail(s"expected two rows, found ${back.size}")
  }

  test("a null case-class field names the field, and a boxed null round-trips") {
    nullFields()
  }

  test("an unsupported case-class field names the field") {
    val caught = intercept[ScarletUnsupportedFailure] {
      Dataset.fromRecords(List.empty[BridgeSamples.Site])
    }
    assert(caught.getMessage.contains("field site of type java.net.URI is not supported"))
  }

  test("case-class schema mismatches, an empty table, and a scalar name the failure") {
    val table = Dataset.fromRecords(List(BridgeSamples.Named(1, "ada")))
    val wide = Dataset.fromRecords(List(BridgeSamples.present))
    val extra = Sql
      .run("select name, id, qty from people", Map("people" -> wide))
      .as[BridgeSamples.Named]
    assert(extra == List(BridgeSamples.Named(7, "ada")))

    val missing = intercept[ScarletUserFailure] {
      Sql.run("select id from people", Map("people" -> table)).as[BridgeSamples.Named]
    }
    assert(missing.getMessage.contains("field name is missing"))

    val kind = intercept[ScarletUserFailure] {
      Sql.run("select name as id from people", Map("people" -> table)).as[BridgeSamples.OnlyId]
    }
    assert(kind.getMessage.contains("field id is Utf8, expected int"))

    val scalar = intercept[ScarletUserFailure] {
      Sql.run("select count(*) from people", Map("people" -> table)).as[BridgeSamples.Named]
    }
    assert(scalar.getMessage.contains("scalar"))

    val empty = Dataset.fromRecords(List.empty[BridgeSamples.Named])
    val none = Sql
      .run("select id, name from people", Map("people" -> empty))
      .as[BridgeSamples.Named]
    assert(none.isEmpty)
    val emptyMissing = intercept[ScarletUserFailure] {
      Sql.run("select id from people", Map("people" -> empty)).as[BridgeSamples.Named]
    }
    assert(emptyMissing.getMessage.contains("field name is missing"))

    val noField = intercept[ScarletUserFailure] {
      Dataset.fromRecords(List.empty[BridgeSamples.Empty])
    }
    assert(noField.getMessage.contains("needs a field"))
  }

  test("Dataset.fromRecords refuses a null element") {
    nullElement()
  }

  test("Dataset.fromRecords refuses a null collection") {
    nullCollection()
  }

  test("QueryResult.as applies options retained by the SQL run") {
    val token = CancellationToken()
    token.cancel()
    val table = Dataset.fromRecords(
      List(BridgeSamples.Named(1, "ada"), BridgeSamples.Named(2, "bea")),
    )
    val tables = Map("people" -> table)
    intercept[CancellationException] {
      Sql
        .run(
          "select id, name from people",
          tables,
          Seq.empty,
          QueryOptions(cancellation = Some(token)),
        )
        .as[BridgeSamples.Named]
    }
    val kept = Sql
      .run("select id, name from people", tables, Seq.empty, QueryOptions())
      .as[BridgeSamples.Named]
    assert(kept == List(BridgeSamples.Named(1, "ada"), BridgeSamples.Named(2, "bea")))
  }

  test("an inaccessible Java record is refused") {
    RecordBridgeTest.inaccessible()
  }

  test(
    "mixed BigDecimal scales align and a timestamp that is not a whole microsecond is refused",
  ) {
    val rows =
      List(BridgeSamples.Money(BigDecimal("1.50")), BridgeSamples.Money(BigDecimal("2.5")))
    val back = Sql
      .run("select price from people", Map("people" -> Dataset.fromRecords(rows)))
      .as[BridgeSamples.Money]
    back match
      case low :: high :: Nil =>
        assert(low.price.scale == 2)
        assert(high.price.scale == 2)
        assert(low.price.bigDecimal == new java.math.BigDecimal("1.50"))
        assert(high.price.bigDecimal == new java.math.BigDecimal("2.50"))
      case _ => fail(s"expected two prices, found ${back.size}")

    val nanos = intercept[ScarletUserFailure] {
      Dataset.fromRecords(List(BridgeSamples.Moment(LocalDateTime.of(2020, 1, 1, 0, 0, 0, 1500))))
    }
    assert(nanos.getMessage.contains("does not fit a timestamp"))
  }

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"))
  private def nullCollection(): Unit =
    val caught = intercept[ScarletUserFailure] {
      Dataset.fromRecords(null.asInstanceOf[Iterable[BridgeSamples.Named]])
    }
    assert(caught.getMessage.contains("rows are null"))

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"))
  private def nullElement(): Unit =
    val rows = List(null.asInstanceOf[BridgeSamples.Named])
    val caught = intercept[ScarletUserFailure] {
      Dataset.fromRecords(rows)
    }
    assert(caught.getMessage.contains("row is null"))

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullFields(): Unit =
    val bare = intercept[ScarletUserFailure] {
      Dataset.fromRecords(List(BridgeSamples.Named(1, null)))
    }
    assert(bare.getMessage.contains("field name is null"))

    val option = intercept[ScarletUserFailure] {
      Dataset.fromRecords(List(BridgeSamples.Nick(null)))
    }
    assert(option.getMessage.contains("field nickname is null"))

    val back = Sql
      .run(
        "select id from people",
        Map("people" -> Dataset.fromRecords(List(BridgeSamples.Boxed(null)))),
      )
      .as[BridgeSamples.Boxed]
    back match
      case only :: Nil => assert(only.id == null)
      case _ => fail(s"expected one boxed row, found ${back.size}")

  private def same(expected: BridgeSamples.Person, found: BridgeSamples.Person): Unit =
    assert(
      expected.copy(payload = Array.emptyByteArray) == found.copy(payload = Array.emptyByteArray),
    )
    assert(java.util.Arrays.equals(expected.payload, found.payload))
    assert(found.amount.scale == expected.amount.scale)

end TestExternalUserRecordBridge

object BridgeSamples:

  final case class Person(
      id: Int,
      qty: Long,
      score: Float,
      ratio: Double,
      active: Boolean,
      name: String,
      nickname: Option[String],
      price: java.math.BigDecimal,
      amount: BigDecimal,
      day: java.time.LocalDate,
      local: java.time.LocalDateTime,
      instant: java.time.Instant,
      clock: java.time.LocalTime,
      token: java.util.UUID,
      payload: Array[Byte],
      boxed: Option[Int],
  )

  final case class Named(id: Int, name: String)

  final case class OnlyId(id: Int)

  final case class Boxed(id: java.lang.Integer)

  final case class Nick(nickname: Option[String])

  final case class Site(site: java.net.URI)

  final case class Money(price: BigDecimal)

  final case class Moment(local: java.time.LocalDateTime)

  final case class Empty()

  val present: Person = Person(
    id = 7,
    qty = 42L,
    score = 1.5f,
    ratio = 2.5d,
    active = true,
    name = "ada",
    nickname = Some("a"),
    price = new java.math.BigDecimal("1.50"),
    amount = BigDecimal("3.25"),
    day = java.time.LocalDate.of(2020, 1, 2),
    local = java.time.LocalDateTime.of(2020, 1, 2, 3, 4, 5),
    instant = java.time.Instant.parse("2020-01-02T03:04:05Z"),
    clock = java.time.LocalTime.of(3, 4, 5),
    token = java.util.UUID.fromString("00112233-4455-6677-8899-aabbccddeeff"),
    payload = Array[Byte](1, 2, 3),
    boxed = Some(9),
  )

  val absent: Person = Person(
    id = 8,
    qty = 9L,
    score = 1.0f,
    ratio = 4.0d,
    active = false,
    name = "bea",
    nickname = None,
    price = new java.math.BigDecimal("4.00"),
    amount = BigDecimal("8.00"),
    day = java.time.LocalDate.of(2021, 6, 7),
    local = java.time.LocalDateTime.of(2021, 6, 7, 8, 9, 10),
    instant = java.time.Instant.parse("2021-06-07T08:09:10Z"),
    clock = java.time.LocalTime.of(8, 9, 10),
    token = java.util.UUID.fromString("ffffffff-ffff-ffff-ffff-ffffffffffff"),
    payload = Array.emptyByteArray,
    boxed = None,
  )
