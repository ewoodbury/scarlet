package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * EXTRACT month, day, hour, second, dow, doy, quarter, and ISO week of an int32 day count or an
 * int64 epoch reuse DateRule and the existing year path. Results match optimize off, the row path,
 * and a small DuckDB oracle. Other extract units still name the node.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlExtract extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultShufflePartitions = 2,
    spillEnabled = false,
    sqlRel = true,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(base)

  override def afterEach(): Unit =
    ScarletConf.set(original)
    ()

  "extract month and day of a date" should "read the calendar parts and keep a null" in {
    val sql =
      "select k, extract(month from d) as month, extract(day from d) as day from calendar order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(2)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Int32(9), Cell.Int32(17)),
    )
    val (columnar, shape) = rows(sql, calendar, optimize = true)
    val (plain, _) = rows(sql, calendar, optimize = false)
    val (rowPath, _) = rows(sql, calendar, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, calendar, Set("d"))) shouldBe true
    shape should include("WideCompute")
  }

  "extract month and day of an epoch" should "use the same calendar day as a timestamp" in {
    val sql =
      """select k,
        |  extract(month from ts) as month,
        |  extract(day from ts) as day,
        |  extract(month from cast('2020-12-31 23:00:00' as timestamp)) as lit_month
        |from stamps
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(2), Cell.Int32(12)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null, Cell.Int32(12)),
      Vector(Cell.Int32(3), Cell.Int32(9), Cell.Int32(17), Cell.Int32(12)),
    )
    val (columnar, shape) = rows(sql, stamps, optimize = true)
    val (plain, _) = rows(sql, stamps, optimize = false)
    val (rowPath, _) = rows(sql, stamps, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    shape should include("WideCompute")
  }

  "extract hour and second of a date" should "be midnight and keep a null" in {
    val sql =
      "select k, extract(hour from d) as hour, extract(second from d) as sec from calendar order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(0), Cell.Int32(0)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Int32(0), Cell.Int32(0)),
    )
    val (columnar, shape) = rows(sql, calendar, optimize = true)
    val (plain, _) = rows(sql, calendar, optimize = false)
    val (rowPath, _) = rows(sql, calendar, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, calendar, Set("d"))) shouldBe true
    shape should include("WideCompute")
  }

  "extract hour and second of an epoch" should "read the clock fields of a timestamp" in {
    val sql =
      """select k,
        |  extract(hour from ts) as hour,
        |  extract(second from ts) as sec,
        |  extract(hour from cast('2020-12-31 23:00:00' as timestamp)) as lit_hour
        |from stamps
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(15), Cell.Int32(0), Cell.Int32(23)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null, Cell.Int32(23)),
      Vector(Cell.Int32(3), Cell.Int32(0), Cell.Int32(0), Cell.Int32(23)),
    )
    val (columnar, shape) = rows(sql, stamps, optimize = true)
    val (plain, _) = rows(sql, stamps, optimize = false)
    val (rowPath, _) = rows(sql, stamps, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    shape should include("WideCompute")
  }

  "extract dow, doy, quarter, and week of a date" should "read the calendar parts and keep a null" in {
    val sql =
      """select k,
        |  extract(dow from d) as dow,
        |  extract(doy from d) as doy,
        |  extract(quarter from d) as quarter,
        |  extract(week from d) as week
        |from calendar
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(4), Cell.Int32(2), Cell.Int32(1), Cell.Int32(1)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Int32(0), Cell.Int32(260), Cell.Int32(3), Cell.Int32(37)),
    )
    val (columnar, shape) = rows(sql, calendar, optimize = true)
    val (plain, _) = rows(sql, calendar, optimize = false)
    val (rowPath, _) = rows(sql, calendar, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, calendar, Set("d"))) shouldBe true
    shape should include("WideCompute")
  }

  "extract dow and week of an epoch" should "use the same calendar day as a timestamp" in {
    val sql =
      """select k,
        |  extract(dow from ts) as dow,
        |  extract(week from ts) as week,
        |  extract(week from cast('2021-01-01 00:00:00' as timestamp)) as lit_week
        |from stamps
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(4), Cell.Int32(1), Cell.Int32(53)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null, Cell.Int32(53)),
      Vector(Cell.Int32(3), Cell.Int32(0), Cell.Int32(37), Cell.Int32(53)),
    )
    val (columnar, shape) = rows(sql, stamps, optimize = true)
    val (plain, _) = rows(sql, stamps, optimize = false)
    val (rowPath, _) = rows(sql, stamps, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    shape should include("WideCompute")
  }

  "extract isodow and isoyear of a date" should "read the ISO parts and keep a null" in {
    val sql =
      """select k,
        |  extract(isodow from d) as isodow,
        |  extract(isoyear from d) as isoyear
        |from calendar
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(4), Cell.Int32(2020)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Int32(7), Cell.Int32(1995)),
    )
    val (columnar, shape) = rows(sql, calendar, optimize = true)
    val (plain, _) = rows(sql, calendar, optimize = false)
    val (rowPath, _) = rows(sql, calendar, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, calendar, Set("d"))) shouldBe true
    shape should include("WideCompute")
  }

  "extract isodow and isoyear of an epoch" should "use the same calendar day as a timestamp" in {
    val sql =
      """select k,
        |  extract(isodow from ts) as isodow,
        |  extract(isoyear from ts) as isoyear,
        |  extract(isoyear from cast('2021-01-01 00:00:00' as timestamp)) as lit_isoyear
        |from stamps
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(4), Cell.Int32(2020), Cell.Int32(2020)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null, Cell.Int32(2020)),
      Vector(Cell.Int32(3), Cell.Int32(7), Cell.Int32(1995), Cell.Int32(2020)),
    )
    val (columnar, shape) = rows(sql, stamps, optimize = true)
    val (plain, _) = rows(sql, stamps, optimize = false)
    val (rowPath, _) = rows(sql, stamps, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    shape should include("WideCompute")
  }

  "extract decade" should "name the node" in {
    val thrown = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select extract(decade from ts) from stamps", stamps)
    }
    thrown.getMessage should include("ExtractExpression")
  }

  private def rows(
      sql: String,
      input: Map[String, DistCollection[WideRow]],
      optimize: Boolean,
      columnar: Boolean = true,
  ): (List[Vector[Cell]], String) =
    ScarletConf.set(base.copy(optimize = optimize, columnarExecution = columnar))
    Sql.run(sql, input) match
      case SqlResult.Rows(result) =>
        val lowered = ColumnarPlanner.lower(result.plan).map(_.shape).getOrElse("none")
        (result.collect().toList.map(_.cells), lowered)
      case SqlResult.Value(_, _) => fail("expected rows")

  private def sameRows(left: List[Vector[Cell]], right: List[Vector[Cell]]): Boolean =
    left.sizeCompare(right) == 0 && left.zip(right).forall((a, b) => sameRow(a, b))

  private def sameRow(left: Vector[Cell], right: Vector[Cell]): Boolean =
    left.sizeCompare(right) == 0 && left.zip(right).forall((a, b) => sameCell(a, b))

  private def sameCell(left: Cell, right: Cell): Boolean = (left, right) match
    case (Cell.Null, Cell.Null) => true
    case (Cell.Utf8(a), Cell.Utf8(b)) => a == b
    case _ =>
      (numeric(left), numeric(right)) match
        case (Some(a), Some(b)) => a.compareTo(b) == 0
        case _ => left == right

  private def numeric(cell: Cell): Option[java.math.BigDecimal] = cell match
    case Cell.Int32(value) => Some(java.math.BigDecimal.valueOf(value.toLong))
    case Cell.Int64(value) => Some(java.math.BigDecimal.valueOf(value))
    case Cell.Float64(value) => Some(java.math.BigDecimal.valueOf(value))
    case Cell.Float32(value) => Some(java.math.BigDecimal.valueOf(value.toDouble))
    case Cell.Decimal(_, scale, unscaled) => Some(java.math.BigDecimal.valueOf(unscaled, scale))
    case _ => None

  private def calendar: Map[String, DistCollection[WideRow]] =
    Map(
      "calendar" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3)),
          WideInput.nullableInts(
            "d",
            Array(day("2020-01-02"), 0, day("1995-09-17")),
            Array(true, false, true),
          ),
        ),
        1,
      ),
    )

  private def stamps: Map[String, DistCollection[WideRow]] =
    Map(
      "stamps" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3)),
          WideInput.nullableLongs(
            "ts",
            Array(epoch("2020-01-02 15:30:00"), 0L, epoch("1995-09-17 00:00:00")),
            Array(true, false, true),
          ),
        ),
        1,
      ),
    )

  private def day(text: String): Int =
    DateRule.parseDay(text).getOrElse(sys.error(text))

  private def epoch(text: String): Long =
    DateRule.parseEpoch(text).getOrElse(sys.error(text))
