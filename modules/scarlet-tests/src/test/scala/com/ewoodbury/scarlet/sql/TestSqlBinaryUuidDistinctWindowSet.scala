package com.ewoodbury.scarlet.sql

import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, UuidRule, WideInput}
import com.ewoodbury.scarlet.execution.{SqlBatch, SqlQueryCheck}

/**
 * SQL `SELECT DISTINCT`, window functions, set operations, `CASE`, `COALESCE`, and `NULLIF` on
 * Binary and Uuid columns.
 *
 * Equality-based `SELECT DISTINCT`, distinct `UNION`/`INTERSECT`/`EXCEPT`, value and ranking
 * windows, set-operation `ORDER BY`, and `CASE`/`COALESCE`/`NULLIF` on Binary and Uuid return
 * values. Equality is by bytes, or by both UUID halves. Window partition and order keys and
 * `ORDER BY` on Binary and Uuid use the same value order. `sum`/`avg` window aggregates stay
 * refused and are pinned by substring. Each supported query checks optimize on, optimize off, and
 * the row path. DuckDB is the value oracle where order is defined or the comparison is a set.
 * Fixtures use three partitions for `events` and two for `more`.
 */
class TestSqlBinaryUuidDistinctWindowSet extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val uuid1Text = "00000000-0000-0000-0000-000000000001"
  private val uuid2Text = "123e4567-e89b-12d3-a456-426614174000"
  private val uuid3Text = "ffffffff-ffff-ffff-ffff-ffffffffffff"
  private val uuid1 = UuidRule.parse(uuid1Text)
  private val uuid2 = UuidRule.parse(uuid2Text)
  private val uuid3 = UuidRule.parse(uuid3Text)

  private val bytesA = BinaryBytes(Array[Byte](1, 2, 3))
  private val bytesB = BinaryBytes(Array[Byte](-1, 0))
  private val emptyBytes = BinaryBytes.empty

  private val events: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5)),
      WideInput.ints("tag", Array(10, 20, 30, 40, 50)),
      WideInput.nullableBinaries(
        "b",
        Array(bytesA, emptyBytes, bytesA, bytesB, emptyBytes),
        Array(true, true, true, true, false),
      ),
      WideInput.nullableUuids(
        "u",
        Array(uuid1._1, uuid2._1, uuid1._1, uuid3._1, 0L),
        Array(uuid1._2, uuid2._2, uuid1._2, uuid3._2, 0L),
        Array(true, true, true, true, false),
      ),
      WideInput.nullableBinaries(
        "b2",
        Array(emptyBytes, bytesB, bytesA, bytesA, emptyBytes),
        Array(false, true, true, true, false),
      ),
      WideInput.nullableUuids(
        "u2",
        Array(0L, uuid3._1, uuid1._1, uuid1._1, 0L),
        Array(0L, uuid3._2, uuid1._2, uuid1._2, 0L),
        Array(false, true, true, true, false),
      ),
      WideInput.strings("s", Array("x", "y", "x", "z", "w")),
    ),
    3,
  )

  private val more: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("tag", Array(15, 25, 35, 45)),
      WideInput.nullableBinaries(
        "b",
        Array(bytesA, bytesB, emptyBytes, emptyBytes),
        Array(true, true, true, false),
      ),
      WideInput.nullableUuids(
        "u",
        Array(uuid1._1, uuid3._1, uuid2._1, 0L),
        Array(uuid1._2, uuid3._2, uuid2._2, 0L),
        Array(true, true, true, false),
      ),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] =
    Map("events" -> events, "more" -> more)

  private val paths: Vector[(Boolean, Boolean)] =
    Vector((true, true), (false, true), (true, false))

  private def checked(sql: String, expected: List[Vector[Cell]]): Unit =
    withClue(sql) {
      val (rows, _) = samePaths(sql, tables)
      rows shouldBe expected
    }

  private def refusedAll(sql: String, expected: String): Unit =
    withClue(sql) {
      paths.foreach { (optimize, columnar) =>
        EngineConfig.set(base.copy(optimize = optimize, columnarExecution = columnar))
        val thrown = the[IllegalArgumentException] thrownBy {
          Sql.run(sql, tables) match
            case QueryResult.Rows(result) => val _ = result.collect()
            case QueryResult.Value(Some(_), _) => fail(s"expected rows: $sql")
            case QueryResult.Value(None, _) => fail("expected a scalar value")
        }
        thrown.getMessage should include(expected)
      }
    }

  private val unionBExpected: List[Vector[Cell]] = List(
    Vector(Cell.Int32(10), Cell.Binary(bytesA)),
    Vector(Cell.Int32(15), Cell.Binary(bytesA)),
    Vector(Cell.Int32(20), Cell.Binary(emptyBytes)),
    Vector(Cell.Int32(25), Cell.Binary(bytesB)),
    Vector(Cell.Int32(30), Cell.Binary(bytesA)),
    Vector(Cell.Int32(35), Cell.Binary(emptyBytes)),
    Vector(Cell.Int32(40), Cell.Binary(bytesB)),
    Vector(Cell.Int32(45), Cell.Null),
    Vector(Cell.Int32(50), Cell.Null),
  )

  private val unionUExpected: List[Vector[Cell]] = List(
    Vector(Cell.Int32(10), Cell.Uuid(uuid1._1, uuid1._2)),
    Vector(Cell.Int32(15), Cell.Uuid(uuid1._1, uuid1._2)),
    Vector(Cell.Int32(20), Cell.Uuid(uuid2._1, uuid2._2)),
    Vector(Cell.Int32(25), Cell.Uuid(uuid3._1, uuid3._2)),
    Vector(Cell.Int32(30), Cell.Uuid(uuid1._1, uuid1._2)),
    Vector(Cell.Int32(35), Cell.Uuid(uuid2._1, uuid2._2)),
    Vector(Cell.Int32(40), Cell.Uuid(uuid3._1, uuid3._2)),
    Vector(Cell.Int32(45), Cell.Null),
    Vector(Cell.Int32(50), Cell.Null),
  )

  private val binA = Cell.Binary(bytesA)
  private val binEmpty = Cell.Binary(emptyBytes)
  private val binB = Cell.Binary(bytesB)
  private val cellU1 = Cell.Uuid(uuid1._1, uuid1._2)
  private val cellU2 = Cell.Uuid(uuid2._1, uuid2._2)
  private val cellU3 = Cell.Uuid(uuid3._1, uuid3._2)

  private val distinctB: List[Vector[Cell]] =
    List(Vector(binA), Vector(binEmpty), Vector(binB), Vector(Cell.Null))

  private val distinctU: List[Vector[Cell]] =
    List(Vector(cellU1), Vector(cellU2), Vector(cellU3), Vector(Cell.Null))

  private val countExpected: List[Vector[Cell]] = List(
    Vector(Cell.Int32(1), Cell.Int64(4), Cell.Int64(4), Cell.Int64(1), Cell.Int64(1)),
    Vector(Cell.Int32(2), Cell.Int64(4), Cell.Int64(4), Cell.Int64(2), Cell.Int64(2)),
    Vector(Cell.Int32(3), Cell.Int64(4), Cell.Int64(4), Cell.Int64(3), Cell.Int64(3)),
    Vector(Cell.Int32(4), Cell.Int64(4), Cell.Int64(4), Cell.Int64(4), Cell.Int64(4)),
    Vector(Cell.Int32(5), Cell.Int64(4), Cell.Int64(4), Cell.Int64(4), Cell.Int64(4)),
  )

  private def duckRows(sql: String): Vector[Vector[Option[String]]] =
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val result = statement.executeQuery(sql)
        try
          val width = result.getMetaData.getColumnCount
          def loop(acc: Vector[Vector[Option[String]]]): Vector[Vector[Option[String]]] =
            if result.next() then
              val row = Vector.tabulate(width)(index => Option(result.getString(index + 1)))
              loop(acc :+ row)
            else acc
          loop(Vector.empty)
        finally result.close()
      finally statement.close()
    finally connection.close()

  "SELECT DISTINCT on Binary and Uuid" should "keep one copy of each value, including null and empty" in {
    checked("select distinct b from events", distinctB)
    checked("select distinct u from events", distinctU)
    checked(
      "select distinct b, tag from events order by tag",
      List(
        Vector(binA, Cell.Int32(10)),
        Vector(binEmpty, Cell.Int32(20)),
        Vector(binA, Cell.Int32(30)),
        Vector(binB, Cell.Int32(40)),
        Vector(Cell.Null, Cell.Int32(50)),
      ),
    )
    checked(
      "select distinct u, tag from events order by tag",
      List(
        Vector(cellU1, Cell.Int32(10)),
        Vector(cellU2, Cell.Int32(20)),
        Vector(cellU1, Cell.Int32(30)),
        Vector(cellU3, Cell.Int32(40)),
        Vector(Cell.Null, Cell.Int32(50)),
      ),
    )
    checked("select distinct b from events limit 2", distinctB.take(2))
    val duckSql =
      """WITH d(b, u) AS (VALUES
        |  (from_hex('010203'), UUID '00000000-0000-0000-0000-000000000001'),
        |  (from_hex(''), UUID '123e4567-e89b-12d3-a456-426614174000'),
        |  (from_hex('010203'), UUID '00000000-0000-0000-0000-000000000001'),
        |  (from_hex('FF00'), UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff'),
        |  (NULL, NULL)
        |)
        |SELECT hex(b) AS b, CAST(u AS VARCHAR) AS u FROM (SELECT DISTINCT b, u FROM d)
        |ORDER BY b NULLS LAST, u NULLS LAST""".stripMargin
    duckRows(duckSql) shouldBe Vector(
      Vector(Some(""), Some(uuid2Text)),
      Vector(Some("010203"), Some(uuid1Text)),
      Vector(Some("FF00"), Some(uuid3Text)),
      Vector(None, None),
    )
  }

  "window count over Binary and Uuid" should "count present values with integer keys" in {
    checked(
      "select id, count(b) over () as cb, count(u) over () as cu, " +
        "count(b) over (order by id) as rb, count(u) over (order by id) as ru " +
        "from events order by id",
      countExpected,
    )
    val duckSql =
      """WITH d(id, b, u) AS (VALUES
        |  (1, from_hex('010203'), UUID '00000000-0000-0000-0000-000000000001'),
        |  (2, from_hex(''), UUID '123e4567-e89b-12d3-a456-426614174000'),
        |  (3, from_hex('010203'), UUID '00000000-0000-0000-0000-000000000001'),
        |  (4, from_hex('FF00'), UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff'),
        |  (5, NULL, NULL)
        |)
        |SELECT id, count(b) OVER () AS cb, count(u) OVER () AS cu,
        |  count(b) OVER (ORDER BY id) AS rb, count(u) OVER (ORDER BY id) AS ru
        |FROM d ORDER BY id""".stripMargin
    duckRows(duckSql) shouldBe Vector(
      Vector(Some("1"), Some("4"), Some("4"), Some("1"), Some("1")),
      Vector(Some("2"), Some("4"), Some("4"), Some("2"), Some("2")),
      Vector(Some("3"), Some("4"), Some("4"), Some("3"), Some("3")),
      Vector(Some("4"), Some("4"), Some("4"), Some("4"), Some("4")),
      Vector(Some("5"), Some("4"), Some("4"), Some("4"), Some("4")),
    )
  }

  "window keys and value offsets over Binary and Uuid" should "return ranking, counts, lag, lead, and frame edges by value" in {
    checked(
      "select id, row_number() over (partition by b order by id) as rn from events order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(2)),
        Vector(Cell.Int32(4), Cell.Int64(1)),
        Vector(Cell.Int32(5), Cell.Int64(1)),
      ),
    )
    checked(
      "select id, rank() over (order by b) as rk from events order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2)),
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(2)),
        Vector(Cell.Int32(4), Cell.Int64(4)),
        Vector(Cell.Int32(5), Cell.Int64(5)),
      ),
    )
    checked(
      "select id, dense_rank() over (partition by b order by id) as rk " +
        "from events order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(2)),
        Vector(Cell.Int32(4), Cell.Int64(1)),
        Vector(Cell.Int32(5), Cell.Int64(1)),
      ),
    )
    checked(
      "select id, count(b) over (partition by b) as c from events order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2)),
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(2)),
        Vector(Cell.Int32(4), Cell.Int64(1)),
        Vector(Cell.Int32(5), Cell.Int64(0)),
      ),
    )
    checked(
      "select id, lag(b) over (order by id) as p from events order by id",
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), binA),
        Vector(Cell.Int32(3), binEmpty),
        Vector(Cell.Int32(4), binA),
        Vector(Cell.Int32(5), binB),
      ),
    )
    checked(
      "select id, lead(b) over (order by id) as n from events order by id",
      List(
        Vector(Cell.Int32(1), binEmpty),
        Vector(Cell.Int32(2), binA),
        Vector(Cell.Int32(3), binB),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
    checked(
      "select id, first_value(b) over (order by id rows between unbounded preceding " +
        "and unbounded following) as fv from events order by id",
      List(
        Vector(Cell.Int32(1), binA),
        Vector(Cell.Int32(2), binA),
        Vector(Cell.Int32(3), binA),
        Vector(Cell.Int32(4), binA),
        Vector(Cell.Int32(5), binA),
      ),
    )
    checked(
      "select id, last_value(b) over (order by id rows between unbounded preceding " +
        "and unbounded following) as lv from events order by id",
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
    checked(
      "select id, first_value(b2 ignore nulls) over (order by id rows between unbounded " +
        "preceding and unbounded following) as fv from events order by id",
      List(
        Vector(Cell.Int32(1), binB),
        Vector(Cell.Int32(2), binB),
        Vector(Cell.Int32(3), binB),
        Vector(Cell.Int32(4), binB),
        Vector(Cell.Int32(5), binB),
      ),
    )
    checked(
      "select id, last_value(b ignore nulls) over (order by id rows between unbounded " +
        "preceding and unbounded following) as lv from events order by id",
      List(
        Vector(Cell.Int32(1), binB),
        Vector(Cell.Int32(2), binB),
        Vector(Cell.Int32(3), binB),
        Vector(Cell.Int32(4), binB),
        Vector(Cell.Int32(5), binB),
      ),
    )
    checked(
      "select id, row_number() over (partition by u order by id) as rn from events order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(2)),
        Vector(Cell.Int32(4), Cell.Int64(1)),
        Vector(Cell.Int32(5), Cell.Int64(1)),
      ),
    )
    checked(
      "select id, rank() over (order by u) as rk from events order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(3)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
        Vector(Cell.Int32(4), Cell.Int64(4)),
        Vector(Cell.Int32(5), Cell.Int64(5)),
      ),
    )
    checked(
      "select id, dense_rank() over (partition by u order by id) as rk " +
        "from events order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(2)),
        Vector(Cell.Int32(4), Cell.Int64(1)),
        Vector(Cell.Int32(5), Cell.Int64(1)),
      ),
    )
    checked(
      "select id, count(u) over (partition by u) as c from events order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2)),
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(2)),
        Vector(Cell.Int32(4), Cell.Int64(1)),
        Vector(Cell.Int32(5), Cell.Int64(0)),
      ),
    )
    checked(
      s"select id, lag(u, 1, '$uuid1Text') over (order by id) as p from events order by id",
      List(
        Vector(Cell.Int32(1), cellU1),
        Vector(Cell.Int32(2), cellU1),
        Vector(Cell.Int32(3), cellU2),
        Vector(Cell.Int32(4), cellU1),
        Vector(Cell.Int32(5), cellU3),
      ),
    )
    checked(
      s"select id, lead(u, 1, '$uuid2Text') over (order by id) as n from events order by id",
      List(
        Vector(Cell.Int32(1), cellU2),
        Vector(Cell.Int32(2), cellU1),
        Vector(Cell.Int32(3), cellU3),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), cellU2),
      ),
    )
    checked(
      "select id, first_value(u) over (order by id rows between unbounded preceding " +
        "and unbounded following) as fv from events order by id",
      List(
        Vector(Cell.Int32(1), cellU1),
        Vector(Cell.Int32(2), cellU1),
        Vector(Cell.Int32(3), cellU1),
        Vector(Cell.Int32(4), cellU1),
        Vector(Cell.Int32(5), cellU1),
      ),
    )
    checked(
      "select id, last_value(u ignore nulls) over (order by id rows between unbounded " +
        "preceding and unbounded following) as lv from events order by id",
      List(
        Vector(Cell.Int32(1), cellU3),
        Vector(Cell.Int32(2), cellU3),
        Vector(Cell.Int32(3), cellU3),
        Vector(Cell.Int32(4), cellU3),
        Vector(Cell.Int32(5), cellU3),
      ),
    )
    val duckSql =
      """WITH d(id, b) AS (VALUES
        |  (1, from_hex('010203')),
        |  (2, from_hex('')),
        |  (3, from_hex('010203')),
        |  (4, from_hex('FF00')),
        |  (5, NULL)
        |)
        |SELECT id, hex(lag(b) OVER (ORDER BY id)) AS p
        |FROM d ORDER BY id""".stripMargin
    duckRows(duckSql) shouldBe Vector(
      Vector(Some("1"), None),
      Vector(Some("2"), Some("010203")),
      Vector(Some("3"), Some("")),
      Vector(Some("4"), Some("010203")),
      Vector(Some("5"), Some("FF00")),
    )
  }

  "sum and avg window aggregates of Binary and Uuid" should "be refused by kind" in {
    refusedAll(
      "select id, sum(b) over (partition by id) as s from events order by id",
      "sum of Binary is not supported",
    )
    refusedAll(
      "select id, sum(u) over (partition by id) as s from events order by id",
      "sum of Uuid is not supported",
    )
    refusedAll(
      "select id, avg(b) over (partition by id) as s from events order by id",
      "avg of Binary is not supported",
    )
    refusedAll(
      "select id, avg(u) over (partition by id) as s from events order by id",
      "avg of Uuid is not supported",
    )
  }

  "UNION ALL on Binary and Uuid" should "keep duplicates, nulls, and empty binaries ordered by tag" in {
    checked(
      "select tag, b from events union all select tag, b from more order by tag",
      unionBExpected,
    )
    checked(
      "select tag, u from events union all select tag, u from more order by tag",
      unionUExpected,
    )
    val duckSql =
      """WITH e(tag, b, u) AS (VALUES
        |  (10, from_hex('010203'), UUID '00000000-0000-0000-0000-000000000001'),
        |  (20, from_hex(''), UUID '123e4567-e89b-12d3-a456-426614174000'),
        |  (30, from_hex('010203'), UUID '00000000-0000-0000-0000-000000000001'),
        |  (40, from_hex('FF00'), UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff'),
        |  (50, NULL, NULL)
        |),
        |m(tag, b, u) AS (VALUES
        |  (15, from_hex('010203'), UUID '00000000-0000-0000-0000-000000000001'),
        |  (25, from_hex('FF00'), UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff'),
        |  (35, from_hex(''), UUID '123e4567-e89b-12d3-a456-426614174000'),
        |  (45, NULL, NULL)
        |)
        |SELECT tag, hex(b) AS b, CAST(u AS VARCHAR) AS u FROM e
        |UNION ALL
        |SELECT tag, hex(b), CAST(u AS VARCHAR) FROM m
        |ORDER BY tag""".stripMargin
    duckRows(duckSql) shouldBe Vector(
      Vector(Some("10"), Some("010203"), Some(uuid1Text)),
      Vector(Some("15"), Some("010203"), Some(uuid1Text)),
      Vector(Some("20"), Some(""), Some(uuid2Text)),
      Vector(Some("25"), Some("FF00"), Some(uuid3Text)),
      Vector(Some("30"), Some("010203"), Some(uuid1Text)),
      Vector(Some("35"), Some(""), Some(uuid2Text)),
      Vector(Some("40"), Some("FF00"), Some(uuid3Text)),
      Vector(Some("45"), None, None),
      Vector(Some("50"), None, None),
    )
  }

  "distinct set operations on Binary and Uuid" should "compare by value, including null and empty" in {
    checked("select b from events union select b from more", distinctB)
    checked("select u from events union select u from more", distinctU)
    checked("select b from events intersect select b from more", distinctB)
    checked("select u from events intersect select u from more", distinctU)
    checked("select b from events except select b from more", List.empty)
    checked("select u from events except select u from more", List.empty)
    checked(
      "select b from events except select b from more where tag = 15",
      List(Vector(binEmpty), Vector(binB), Vector(Cell.Null)),
    )
    checked(
      "select u from events except select u from more where tag = 15",
      List(Vector(cellU2), Vector(cellU3), Vector(Cell.Null)),
    )
    val duckSql =
      """WITH e(b) AS (VALUES (from_hex('010203')), (from_hex('')), (from_hex('010203')),
        |  (from_hex('FF00')), (NULL)),
        |m(b) AS (VALUES (from_hex('010203')), (from_hex('FF00')), (from_hex('')), (NULL))
        |SELECT hex(b) AS b FROM (SELECT b FROM e UNION SELECT b FROM m)
        |ORDER BY b NULLS LAST""".stripMargin
    duckRows(duckSql) shouldBe Vector(
      Vector(Some("")),
      Vector(Some("010203")),
      Vector(Some("FF00")),
      Vector(None),
    )
  }

  "set operations with mismatched arms" should "name the disagreement" in {
    refusedAll(
      "select u from events union all select b from more",
      "union column kinds disagree",
    )
    refusedAll(
      "select b from events union all select s from events",
      "union column kinds disagree",
    )
    refusedAll(
      "select b from events union all select tag from events",
      "union column kinds disagree",
    )
    refusedAll(
      "select u from events intersect select b from more",
      "union column kinds disagree",
    )
    refusedAll(
      "select b from events except select s from events",
      "union column kinds disagree",
    )
  }

  "ordering a Binary or Uuid set-operation result" should "order by unsigned bytes and UUID halves" in {
    checked(
      "select tag, b from events union all select tag, b from more order by b, tag",
      List(
        Vector(Cell.Int32(20), binEmpty),
        Vector(Cell.Int32(35), binEmpty),
        Vector(Cell.Int32(10), binA),
        Vector(Cell.Int32(15), binA),
        Vector(Cell.Int32(30), binA),
        Vector(Cell.Int32(25), binB),
        Vector(Cell.Int32(40), binB),
        Vector(Cell.Int32(45), Cell.Null),
        Vector(Cell.Int32(50), Cell.Null),
      ),
    )
    checked(
      "select tag, u from events union all select tag, u from more order by u, tag",
      List(
        Vector(Cell.Int32(10), cellU1),
        Vector(Cell.Int32(15), cellU1),
        Vector(Cell.Int32(30), cellU1),
        Vector(Cell.Int32(20), cellU2),
        Vector(Cell.Int32(35), cellU2),
        Vector(Cell.Int32(25), cellU3),
        Vector(Cell.Int32(40), cellU3),
        Vector(Cell.Int32(45), Cell.Null),
        Vector(Cell.Int32(50), Cell.Null),
      ),
    )
    checked(
      "select b from events order by b",
      List(
        Vector(binEmpty),
        Vector(binA),
        Vector(binA),
        Vector(binB),
        Vector(Cell.Null),
      ),
    )
    checked(
      "select u from events order by u",
      List(
        Vector(cellU1),
        Vector(cellU1),
        Vector(cellU2),
        Vector(cellU3),
        Vector(Cell.Null),
      ),
    )
  }

  "CASE, COALESCE, and NULLIF producing Binary or Uuid" should "copy the chosen value, including null" in {
    checked(
      "select id, case when id = 1 then b else b2 end as x from events order by id",
      List(
        Vector(Cell.Int32(1), binA),
        Vector(Cell.Int32(2), binB),
        Vector(Cell.Int32(3), binA),
        Vector(Cell.Int32(4), binA),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
    checked(
      "select id, case when id = 1 then u else u2 end as x from events order by id",
      List(
        Vector(Cell.Int32(1), cellU1),
        Vector(Cell.Int32(2), cellU3),
        Vector(Cell.Int32(3), cellU1),
        Vector(Cell.Int32(4), cellU1),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
    checked(
      "select id, case when id = 1 then b else null end as x from events order by id",
      List(
        Vector(Cell.Int32(1), binA),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
    checked(
      "select id, case when id = 1 then u else null end as x from events order by id",
      List(
        Vector(Cell.Int32(1), cellU1),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
    // CASE without ELSE yields NULL for the rows whose WHEN is not true, as DuckDB does.
    checked(
      "select id, case when id = 1 then b end as x from events order by id",
      List(
        Vector(Cell.Int32(1), binA),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
    checked(
      "select id, case when id = 1 then u end as x from events order by id",
      List(
        Vector(Cell.Int32(1), cellU1),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
    refusedAll(
      "select id, case when id = 1 then b else u end as x from events order by id",
      "CASE is not supported",
    )
    checked(
      "select id, coalesce(b, b2) as x from events order by id",
      List(
        Vector(Cell.Int32(1), binA),
        Vector(Cell.Int32(2), binEmpty),
        Vector(Cell.Int32(3), binA),
        Vector(Cell.Int32(4), binB),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
    checked(
      "select id, coalesce(null, u, u2) as x from events order by id",
      List(
        Vector(Cell.Int32(1), cellU1),
        Vector(Cell.Int32(2), cellU2),
        Vector(Cell.Int32(3), cellU1),
        Vector(Cell.Int32(4), cellU3),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
    refusedAll(
      "select id, coalesce(b, u) as x from events order by id",
      "that function is not supported",
    )
    refusedAll(
      "select id, coalesce(b, s) as x from events order by id",
      "that function is not supported",
    )
    checked(
      "select id, nullif(b, b2) as x from events order by id",
      List(
        Vector(Cell.Int32(1), binA),
        Vector(Cell.Int32(2), binEmpty),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), binB),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
    checked(
      "select id, nullif(u, u2) as x from events order by id",
      List(
        Vector(Cell.Int32(1), cellU1),
        Vector(Cell.Int32(2), cellU2),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), cellU3),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
    checked(
      "select id, nullif(b, null) as x from events order by id",
      List(
        Vector(Cell.Int32(1), binA),
        Vector(Cell.Int32(2), binEmpty),
        Vector(Cell.Int32(3), binA),
        Vector(Cell.Int32(4), binB),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
    refusedAll(
      "select id, nullif(b, u) as x from events order by id",
      "that function is not supported",
    )
  }

end TestSqlBinaryUuidDistinctWindowSet
