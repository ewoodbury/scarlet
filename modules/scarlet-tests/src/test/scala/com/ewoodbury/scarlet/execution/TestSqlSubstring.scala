package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/** `substring` and `substr` on both paths, including the comma form and a missing length. */
class TestSqlSubstring extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultShufflePartitions = 2,
    spillEnabled = false,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(base)

  override def afterEach(): Unit =
    ScarletConf.set(original)
    ()

  "a column" should "keep the first two units, an empty string, and a null" in {
    val sql = "select id, phone, substring(phone from 1 for 2) from customer order by id"
    val tables = Map("customer" -> phones())
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("12345"), Cell.Utf8("12")),
      Vector(Cell.Int32(2), Cell.Utf8(""), Cell.Utf8("")),
      Vector(Cell.Int32(3), Cell.Null, Cell.Null),
      Vector(Cell.Int32(4), Cell.Utf8("a"), Cell.Utf8("a")),
      Vector(Cell.Int32(5), Cell.Utf8("é"), Cell.Utf8("é")),
    )
    cells(sql, tables, columnar = true) shouldBe expected
    cells(sql, tables, columnar = false) shouldBe expected
  }

  "one code unit" should "split a combining character and keep a single-unit character" in {
    val sql = "select id, substring(phone from 1 for 1) from customer order by id"
    val tables = Map("customer" -> units())
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("e")),
      Vector(Cell.Int32(2), Cell.Utf8("é")),
    )
    cells(sql, tables, columnar = true) shouldBe expected
    cells(sql, tables, columnar = false) shouldBe expected
    val pair = "select substring(phone from 1 for 2) from customer"
    val both = List(Vector(Cell.Utf8("e\u0301")))
    cells(pair, Map("customer" -> onePhone("e\u0301")), columnar = true) shouldBe both
    cells(pair, Map("customer" -> onePhone("e\u0301")), columnar = false) shouldBe both
  }

  "a start past the end" should "be empty" in {
    val sql = "select substring(phone from 6 for 2) from customer"
    val tables = Map("customer" -> onePhone("12345"))
    val expected = List(Vector(Cell.Utf8("")))
    cells(sql, tables, columnar = true) shouldBe expected
    cells(sql, tables, columnar = false) shouldBe expected
  }

  "a zero length" should "be empty" in {
    val sql = "select substring(phone from 1 for 0) from customer"
    val tables = Map("customer" -> onePhone("12345"))
    val expected = List(Vector(Cell.Utf8("")))
    cells(sql, tables, columnar = true) shouldBe expected
    cells(sql, tables, columnar = false) shouldBe expected
  }

  "parentheses" should "unwrap literal bounds" in {
    val sql = "select substring(phone from (1) for (2)) from customer"
    val tables = Map("customer" -> onePhone("12345"))
    val expected = List(Vector(Cell.Utf8("12")))
    cells(sql, tables, columnar = true) shouldBe expected
    cells(sql, tables, columnar = false) shouldBe expected
  }

  "a comma form" should "keep the same slice as the FROM / FOR form" in {
    val sql =
      "select id, substring(phone, 1, 2) as a, substr(phone, 1, 2) as b from customer order by id"
    val tables = Map("customer" -> phones())
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("12"), Cell.Utf8("12")),
      Vector(Cell.Int32(2), Cell.Utf8(""), Cell.Utf8("")),
      Vector(Cell.Int32(3), Cell.Null, Cell.Null),
      Vector(Cell.Int32(4), Cell.Utf8("a"), Cell.Utf8("a")),
      Vector(Cell.Int32(5), Cell.Utf8("é"), Cell.Utf8("é")),
    )
    cells(sql, tables, columnar = true) shouldBe expected
    cells(sql, tables, columnar = false) shouldBe expected
  }

  "a missing length" should "return the rest of the string" in {
    val sql =
      """select id,
        |  substring(phone from 2) as from_start,
        |  substring(phone, 2) as comma,
        |  substr(phone, 2) as alias
        |from customer order by id""".stripMargin
    val tables = Map("customer" -> phones())
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("2345"), Cell.Utf8("2345"), Cell.Utf8("2345")),
      Vector(Cell.Int32(2), Cell.Utf8(""), Cell.Utf8(""), Cell.Utf8("")),
      Vector(Cell.Int32(3), Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Int32(4), Cell.Utf8(""), Cell.Utf8(""), Cell.Utf8("")),
      Vector(Cell.Int32(5), Cell.Utf8(""), Cell.Utf8(""), Cell.Utf8("")),
    )
    cells(sql, tables, columnar = true) shouldBe expected
    cells(sql, tables, columnar = false) shouldBe expected
  }

  "a missing from" should "name the function" in {
    refused("select substring(phone for 2) from customer", "Function")
  }

  "a column bound" should "name the column" in {
    refused("select substring(phone from id for 2) from customer", "Column")
  }

  "a start below 1" should "name the literal" in {
    refused("select substring(phone from 0 for 2) from customer", "LongValue")
  }

  "a negative length" should "name the sign" in {
    refused("select substring(phone from 1 for -1) from customer", "SignedExpression")
  }

  "an int column" should "name the kind" in {
    refused(
      "select substring(id from 1 for 2) from customer",
      "substring of Int32 is not supported",
    )
    refused("select substr(id, 1, 2) from customer", "substr of Int32 is not supported")
  }

  "a folded literal" should "slice in the select list" in {
    val sql = "select substring('hello', 2, 3) as s, substr('hello' from 2) as rest from customer"
    val tables = Map("customer" -> onePhone("x"))
    val expected = List(Vector(Cell.Utf8("ell"), Cell.Utf8("ello")))
    cells(sql, tables, columnar = true) shouldBe expected
    cells(sql, tables, columnar = false) shouldBe expected
  }

  private def cells(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case SqlResult.Rows(rows) =>
        val shape = ColumnarPlanner.lower(rows.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        rows.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")

  private def refused(sql: String, node: String): Unit =
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(sql, Map("customer" -> phones()))
    }
    thrown.getMessage should include(node)

  private def phones(): DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5)),
        WideInput.nullableStrings(
          "phone",
          Array("12345", "", "", "a", "é"),
          Array(true, true, false, true, true),
        ),
      ),
      2,
    )

  private def units(): DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2)),
        WideInput.strings("phone", Array("e\u0301", "é")),
      ),
      2,
    )

  private def onePhone(phone: String): DistCollection[WideRow] =
    DistCollection.ofColumns(Vector(WideInput.strings("phone", Array(phone))), 1)
