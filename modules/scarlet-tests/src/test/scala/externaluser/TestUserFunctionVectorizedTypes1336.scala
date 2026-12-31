package externaluser

import java.lang.invoke.MethodHandles
import java.util.UUID

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import userfunctions.{UserFunctionFixtures, VectorizedTypeFixtures1336}

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.{BinaryBytes, Cell, Row}
import com.ewoodbury.scarlet.javaapi.Table
import com.ewoodbury.scarlet.javaapi.sql.{Engine, SqlFunction, SqlFunctions}
import com.ewoodbury.scarlet.sql.*

final class TestUserFunctionVectorizedTypes1336 extends AnyFunSuite with Matchers:

  private def function(owner: Class[?], name: String): SqlFunction =
    SqlFunction.of(MethodHandles.lookup(), owner, name)

  private def cells(dataset: Dataset[Row]): Vector[Cell] =
    dataset.collect().toVector.map(_.cells.lastOption.getOrElse(fail("expected a cell")))

  test("int signatures run through hidden-class loops, nulls stay null") {
    val nullable = Dataset.fromColumns(
      Vector(
        Column.nullableInt32("a", Array(1, 2, 0, 5), Array(true, true, true, false)),
        Column.nullableInt32("b", Array(10, 20, 30, 40), Array(true, true, true, false)),
      ),
    )
    cells(
      nullable
        .withFunctionColumn("r", function(classOf[VectorizedTypeFixtures1336], "addInt"), "a", "b"),
    ) shouldBe Vector(
      Cell.Int32(11),
      Cell.Int32(22),
      Cell.Int32(30),
      Cell.Null,
    )
    cells(
      nullable
        .withFunctionColumn("r", function(classOf[VectorizedTypeFixtures1336], "widenInt"), "a"),
    ) shouldBe Vector(
      Cell.Int64(100L),
      Cell.Int64(200L),
      Cell.Int64(0L),
      Cell.Null,
    )
    cells(
      nullable
        .withFunctionColumn("r", function(classOf[VectorizedTypeFixtures1336], "halveInt"), "a"),
    ) shouldBe Vector(
      Cell.Float64(0.5),
      Cell.Float64(1.0),
      Cell.Float64(0.0),
      Cell.Null,
    )
    cells(
      nullable
        .withFunctionColumn("r", function(classOf[VectorizedTypeFixtures1336], "positiveInt"), "a"),
    ) shouldBe Vector(
      Cell.Bool(true),
      Cell.Bool(true),
      Cell.Bool(false),
      Cell.Null,
    )
    cells(
      nullable.withFunctionColumn(
        "r",
        function(classOf[VectorizedTypeFixtures1336], "betweenInts"),
        "a",
        "b",
      ),
    ) shouldBe Vector(
      Cell.Bool(true),
      Cell.Bool(true),
      Cell.Bool(true),
      Cell.Null,
    )
  }

  test("long and text predicates run through hidden-class loops") {
    val nullable = Dataset.fromColumns(
      Vector(
        Column.nullableInt64("a", Array(2L, 3L, 0L, 5L), Array(true, true, true, false)),
        Column.nullableInt64("b", Array(1L, 2L, 3L, 4L), Array(true, true, true, false)),
        Column.nullableUtf8("s", Array("apple", "1x", "", "z"), Array(true, true, true, false)),
      ),
    )
    cells(
      nullable
        .withFunctionColumn("r", function(classOf[VectorizedTypeFixtures1336], "evenLong"), "a"),
    ) shouldBe Vector(
      Cell.Bool(true),
      Cell.Bool(false),
      Cell.Bool(true),
      Cell.Null,
    )
    cells(
      nullable.withFunctionColumn(
        "r",
        function(classOf[VectorizedTypeFixtures1336], "belowLongs"),
        "a",
        "b",
      ),
    ) shouldBe Vector(
      Cell.Bool(false),
      Cell.Bool(false),
      Cell.Bool(true),
      Cell.Null,
    )
    cells(
      nullable
        .withFunctionColumn("r", function(classOf[VectorizedTypeFixtures1336], "hasLetter"), "s"),
    ) shouldBe Vector(
      Cell.Bool(true),
      Cell.Bool(false),
      Cell.Bool(false),
      Cell.Null,
    )
  }

  test("float and boolean loops, nulls stay null") {
    val nullable = Dataset.fromColumns(
      Vector(
        Column
          .nullableFloat32("a", Array(1.5f, -2.5f, 0.0f, 9.0f), Array(true, true, true, false)),
        Column.nullableFloat32("b", Array(2.0f, 2.0f, 2.0f, 2.0f), Array(true, true, true, false)),
        Column.nullableBool(
          "flag",
          Array(true, false, true, false),
          Array(true, true, true, false),
        ),
      ),
    )
    cells(
      nullable
        .withFunctionColumn("r", function(classOf[VectorizedTypeFixtures1336], "negateFloat"), "a"),
    ) shouldBe Vector(
      Cell.Float32(-1.5f),
      Cell.Float32(2.5f),
      Cell.Float32(0.0f),
      Cell.Null,
    )
    cells(
      nullable.withFunctionColumn(
        "r",
        function(classOf[VectorizedTypeFixtures1336], "addFloat"),
        "a",
        "b",
      ),
    ) shouldBe Vector(
      Cell.Float32(3.5f),
      Cell.Float32(-0.5f),
      Cell.Float32(2.0f),
      Cell.Null,
    )
    cells(
      nullable
        .withFunctionColumn("r", function(classOf[VectorizedTypeFixtures1336], "notBool"), "flag"),
    ) shouldBe Vector(
      Cell.Bool(false),
      Cell.Bool(true),
      Cell.Bool(false),
      Cell.Null,
    )
  }

  test("temporal loops advance one unit and respect nulls and acceptNulls") {
    val nullable = Dataset.fromColumns(
      Vector(
        Column.nullableDate("d", Array(0, 19789, 5, 0), Array(true, true, true, false)),
        Column.nullableTimestamp(
          "t",
          Array(0L, 1000000L, 500000L, 0L),
          Array(true, true, true, false),
        ),
        Column.nullableTime(
          "h",
          Array(0L, 3600000000L, 5000000L, 0L),
          Array(true, true, true, false),
        ),
      ),
    )
    cells(
      nullable.withFunctionColumn("r", function(classOf[UserFunctionFixtures], "nextDate"), "d"),
    ) shouldBe Vector(
      Cell.Date(1),
      Cell.Date(19790),
      Cell.Date(6),
      Cell.Null,
    )
    cells(
      nullable.withFunctionColumn("r", function(classOf[UserFunctionFixtures], "nextInstant"), "t"),
    ) shouldBe Vector(
      Cell.Timestamp(1000000L),
      Cell.Timestamp(2000000L),
      Cell.Timestamp(1500000L),
      Cell.Null,
    )
    cells(
      nullable.withFunctionColumn("r", function(classOf[UserFunctionFixtures], "nextTime"), "h"),
    ) shouldBe Vector(
      Cell.Time(1000L),
      Cell.Time(3600001000L),
      Cell.Time(5001000L),
      Cell.Null,
    )
    cells(
      nullable.withFunctionColumn(
        "r",
        function(classOf[UserFunctionFixtures], "nullableNextDate").acceptNulls(),
        "d",
      ),
    ) shouldBe Vector(Cell.Date(1), Cell.Date(19790), Cell.Date(6), Cell.Date(0))
  }

  test("binary, uuid and decimal loops copy values and respect nulls") {
    val first = BinaryBytes(Array[Byte](1, 2))
    val second = BinaryBytes(Array[Byte](3))
    val empty = BinaryBytes.empty
    val uuid1 = UUID.fromString("00000000-0000-0000-0000-000000000001")
    val uuid2 = UUID.fromString("00000000-0000-0000-0000-000000000002")
    val nullable = Dataset.fromColumns(
      Vector(
        Column.nullableBinary(
          "bin",
          Array(first, second, empty, first),
          Array(true, true, true, false),
        ),
        Column.nullableUuid(
          "id",
          Array(uuid1.getMostSignificantBits, uuid2.getMostSignificantBits, 0L, 0L),
          Array(1L, 2L, 3L, 4L),
          Array(true, true, true, false),
        ),
        Column.nullableDecimal(
          "amt",
          10,
          2,
          Array(125L, -250L, 100L, 0L),
          Array(true, true, true, false),
        ),
      ),
    )
    cells(
      nullable
        .withFunctionColumn("r", function(classOf[UserFunctionFixtures], "echoBinary"), "bin"),
    ) shouldBe Vector(
      Cell.Binary(first),
      Cell.Binary(second),
      Cell.Binary(empty),
      Cell.Null,
    )
    cells(
      nullable.withFunctionColumn("r", function(classOf[UserFunctionFixtures], "echoUuid"), "id"),
    ) shouldBe Vector(
      Cell.Uuid(uuid1.getMostSignificantBits, 1L),
      Cell.Uuid(uuid2.getMostSignificantBits, 2L),
      Cell.Uuid(0L, 3L),
      Cell.Null,
    )
    cells(
      nullable.withFunctionColumn(
        "r",
        function(classOf[UserFunctionFixtures], "echoDecimal").decimalResult(10, 2),
        "amt",
      ),
    ) shouldBe Vector(
      Cell.Decimal(10, 2, 125L),
      Cell.Decimal(10, 2, -250L),
      Cell.Decimal(10, 2, 100L),
      Cell.Null,
    )
  }

  test("decimal results round half up to the declared scale") {
    val dataset = Dataset.fromColumns(
      Vector(Column.decimal("amt", 10, 3, Array(1255L, 1244L, -1255L))),
    )
    cells(
      dataset.withFunctionColumn(
        "r",
        function(classOf[VectorizedTypeFixtures1336], "identityDecimal").decimalResult(10, 2),
        "amt",
      ),
    ) shouldBe Vector(
      Cell.Decimal(10, 2, 126L),
      Cell.Decimal(10, 2, 124L),
      Cell.Decimal(10, 2, -126L),
    )
  }

  test("a decimal result that does not fit the declared precision is refused") {
    val dataset = Dataset.fromColumns(
      Vector(Column.decimal("amt", 10, 2, Array(125L))),
    )
    val failure = intercept[IllegalArgumentException] {
      dataset
        .withFunctionColumn(
          "r",
          function(classOf[VectorizedTypeFixtures1336], "identityDecimal").decimalResult(2, 2),
          "amt",
        )
        .collect()
    }
    failure.getMessage should include("decimal value does not fit precision 2")
  }

  test("CASE masks skip unchosen arms through the loop") {
    val functions = SqlFunctions
      .builder()
      .add("failInt", function(classOf[VectorizedTypeFixtures1336], "failInt"))
      .build()
    val engine = Engine.create(functions)
    try
      val table = Table.builder().int32("v", Array(1, 0, 2)).build()
      val map = new java.util.HashMap[String, Table]()
      map.put("t", table)
      val rows = engine
        .sql("select case when v <> 0 then failInt(v) end from t order by v", map)
        .rows()
      rows.length shouldBe 3
      Option(rows(0).values()(0)).isEmpty shouldBe true
    finally engine.close()
  }

  test("a loop exception names the function and keeps the cause") {
    val functions = SqlFunctions
      .builder()
      .add("failInt", function(classOf[VectorizedTypeFixtures1336], "failInt"))
      .build()
    val engine = Engine.create(functions)
    try
      val table = Table.builder().int32("v", Array(1, 0)).build()
      val map = new java.util.HashMap[String, Table]()
      map.put("t", table)
      val failure = intercept[IllegalArgumentException] {
        engine.sql("select failInt(v) from t", map).rows()
      }
      failure.getMessage should include("failInt")
      failure.getCause shouldBe a[IllegalStateException]
    finally engine.close()
  }
