package com.ewoodbury.scarlet.sql

import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, UuidRule, WideInput}
import com.ewoodbury.scarlet.execution.{SqlBatch, SqlQueryCheck}

/**
 * Binary and Uuid as ORDER BY, group, distinct, join, and window keys.
 *
 * Binary orders as unsigned bytes, shorter prefix first. Uuid orders the most significant long as
 * unsigned, then the least significant long as unsigned. Nulls order last. Grouping drops a null
 * key and keeps an empty binary. Join keys compare by value and never match nulls. Each supported
 * query checks optimize on, optimize off, and the row path, and representative shapes check
 * DuckDB. Fixtures use three partitions for `events`, two for `keys` and `more`.
 */
class TestSqlBinaryUuidKeys extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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
      WideInput.strings("s", Array("x", "y", "x", "z", "w")),
    ),
    3,
  )

  private val keys: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("kid", Array(1, 2, 3)),
      WideInput.nullableBinaries(
        "kb",
        Array(bytesA, bytesB, emptyBytes),
        Array(true, true, true),
      ),
      WideInput.nullableUuids(
        "ku",
        Array(uuid1._1, uuid3._1, uuid2._1),
        Array(uuid1._2, uuid3._2, uuid2._2),
        Array(true, true, true),
      ),
    ),
    2,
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
    Map("events" -> events, "keys" -> keys, "more" -> more)

  private val binA = Cell.Binary(bytesA)
  private val binEmpty = Cell.Binary(emptyBytes)
  private val binB = Cell.Binary(bytesB)
  private val cellU1 = Cell.Uuid(uuid1._1, uuid1._2)
  private val cellU2 = Cell.Uuid(uuid2._1, uuid2._2)
  private val cellU3 = Cell.Uuid(uuid3._1, uuid3._2)

  private def checked(sql: String, expected: List[Vector[Cell]]): Unit =
    withClue(sql) {
      val (rows, _) = samePaths(sql, tables)
      rows shouldBe expected
    }

  private def scalar(sql: String): Long =
    val values = Vector((true, true), (false, true), (true, false)).map { (optimize, columnar) =>
      EngineConfig.set(base.copy(optimize = optimize, columnarExecution = columnar))
      Sql.run(sql, tables) match
        case QueryResult.Value(Some(value), _) => value
        case QueryResult.Value(None, _) => fail(s"expected a scalar: $sql")
        case QueryResult.Rows(_) => fail(s"expected a scalar: $sql")
    }
    values.distinct match
      case Vector(value) => value
      case other => fail(s"paths disagreed for $sql: $other")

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

  private def duckInts(sql: String): Vector[Vector[Option[Int]]] =
    duckRows(sql).map(_.map(_.map(_.toInt)))

  "ORDER BY on Binary and Uuid" should "order by unsigned bytes and UUID halves, nulls last" in {
    checked(
      "select id from events order by b, id",
      List(
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(5)),
      ),
    )
    checked(
      "select id from events order by b desc, id",
      List(
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(5)),
      ),
    )
    checked(
      "select id from events order by u, id",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(5)),
      ),
    )
    checked(
      "select id from events order by u desc, id",
      List(
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(5)),
      ),
    )
    checked(
      "select id from events order by b desc, id limit 3",
      List(Vector(Cell.Int32(4)), Vector(Cell.Int32(1)), Vector(Cell.Int32(3))),
    )
    checked(
      "select id from events order by u desc, id limit 3",
      List(Vector(Cell.Int32(4)), Vector(Cell.Int32(2)), Vector(Cell.Int32(1))),
    )
    checked(
      "select id from events order by s, b, id",
      List(
        Vector(Cell.Int32(5)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(4)),
      ),
    )
    checked(
      "select distinct b from events order by b",
      List(Vector(binEmpty), Vector(binA), Vector(binB), Vector(Cell.Null)),
    )
    checked(
      "select distinct u from events order by u",
      List(Vector(cellU1), Vector(cellU2), Vector(cellU3), Vector(Cell.Null)),
    )
    checked(
      "select b from events union select b from more order by b",
      List(Vector(binEmpty), Vector(binA), Vector(binB), Vector(Cell.Null)),
    )
    checked(
      "select u from events union select u from more order by u",
      List(Vector(cellU1), Vector(cellU2), Vector(cellU3), Vector(Cell.Null)),
    )
    duckInts(
      """WITH d(id, b, u) AS (VALUES
        |  (1, from_hex('010203'), UUID '00000000-0000-0000-0000-000000000001'),
        |  (2, from_hex(''), UUID '123e4567-e89b-12d3-a456-426614174000'),
        |  (3, from_hex('010203'), UUID '00000000-0000-0000-0000-000000000001'),
        |  (4, from_hex('FF00'), UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff'),
        |  (5, NULL, NULL)
        |)
        |SELECT id FROM d ORDER BY b, id""".stripMargin,
    ) shouldBe Vector(
      Vector(Some(2)),
      Vector(Some(1)),
      Vector(Some(3)),
      Vector(Some(4)),
      Vector(Some(5)),
    )
    duckInts(
      """WITH d(id, u) AS (VALUES
        |  (1, UUID '00000000-0000-0000-0000-000000000001'),
        |  (2, UUID '123e4567-e89b-12d3-a456-426614174000'),
        |  (3, UUID '00000000-0000-0000-0000-000000000001'),
        |  (4, UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff'),
        |  (5, NULL)
        |)
        |SELECT id FROM d ORDER BY u DESC, id""".stripMargin,
    ) shouldBe Vector(
      Vector(Some(4)),
      Vector(Some(2)),
      Vector(Some(1)),
      Vector(Some(3)),
      Vector(Some(5)),
    )
  }

  "GROUP BY on Binary and Uuid" should "group by value, keep one null group, and keep empty binaries" in {
    checked(
      "select b, count(*) as c from events group by b order by b",
      List(
        Vector(binEmpty, Cell.Int64(1)),
        Vector(binA, Cell.Int64(2)),
        Vector(binB, Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
    )
    checked(
      "select u, count(*) as c from events group by u order by u",
      List(
        Vector(cellU1, Cell.Int64(2)),
        Vector(cellU2, Cell.Int64(1)),
        Vector(cellU3, Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
    )
    checked(
      "select b, count(*) as c from events group by b order by b desc",
      List(
        Vector(binB, Cell.Int64(1)),
        Vector(binA, Cell.Int64(2)),
        Vector(binEmpty, Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
    )
    checked(
      "select b, u, count(*) as c from events group by b, u order by b, u",
      List(
        Vector(binEmpty, cellU2, Cell.Int64(1)),
        Vector(binA, cellU1, Cell.Int64(2)),
        Vector(binB, cellU3, Cell.Int64(1)),
        Vector(Cell.Null, Cell.Null, Cell.Int64(1)),
      ),
    )
    checked(
      "select b, sum(tag) as s, min(tag) as mn, max(tag) as mx, count(*) as c " +
        "from events group by b order by b",
      List(
        Vector(binEmpty, Cell.Int64(20), Cell.Int32(20), Cell.Int32(20), Cell.Int64(1)),
        Vector(binA, Cell.Int64(40), Cell.Int32(10), Cell.Int32(30), Cell.Int64(2)),
        Vector(binB, Cell.Int64(40), Cell.Int32(40), Cell.Int32(40), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(50), Cell.Int32(50), Cell.Int32(50), Cell.Int64(1)),
      ),
    )
    duckRows(
      """WITH d(b, c) AS (VALUES
        |  (from_hex('010203'), 10),
        |  (from_hex(''), 20),
        |  (from_hex('010203'), 30),
        |  (from_hex('FF00'), 40),
        |  (NULL, 50)
        |)
        |SELECT hex(b), count(*), sum(c) FROM d GROUP BY b ORDER BY b""".stripMargin,
    ) shouldBe Vector(
      Vector(Some(""), Some("1"), Some("20")),
      Vector(Some("010203"), Some("2"), Some("40")),
      Vector(Some("FF00"), Some("1"), Some("40")),
      Vector(None, Some("1"), Some("50")),
    )
    duckRows(
      """WITH d(u, c) AS (VALUES
        |  (UUID '00000000-0000-0000-0000-000000000001', 10),
        |  (UUID '123e4567-e89b-12d3-a456-426614174000', 20),
        |  (UUID '00000000-0000-0000-0000-000000000001', 30),
        |  (UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff', 40),
        |  (NULL, 50)
        |)
        |SELECT CAST(u AS VARCHAR), count(*) FROM d GROUP BY u ORDER BY u""".stripMargin,
    ) shouldBe Vector(
      Vector(Some(uuid1Text), Some("2")),
      Vector(Some(uuid2Text), Some("1")),
      Vector(Some(uuid3Text), Some("1")),
      Vector(None, Some("1")),
    )
  }

  "count(distinct) on Binary and Uuid" should "count distinct present values scalar and grouped" in {
    scalar("select count(distinct b) as c from events") shouldBe 3L
    scalar("select count(distinct u) as c from events") shouldBe 3L
    scalar("select count(distinct b) as c from events where id = 5") shouldBe 0L
    scalar("select count(distinct u) as c from events where id = 99") shouldBe 0L
    checked(
      "select tag, count(distinct b) as c from events group by tag order by tag",
      List(
        Vector(Cell.Int32(10), Cell.Int64(1)),
        Vector(Cell.Int32(20), Cell.Int64(1)),
        Vector(Cell.Int32(30), Cell.Int64(1)),
        Vector(Cell.Int32(40), Cell.Int64(1)),
        Vector(Cell.Int32(50), Cell.Int64(0)),
      ),
    )
    checked(
      "select tag, count(distinct u) as c from events group by tag order by tag",
      List(
        Vector(Cell.Int32(10), Cell.Int64(1)),
        Vector(Cell.Int32(20), Cell.Int64(1)),
        Vector(Cell.Int32(30), Cell.Int64(1)),
        Vector(Cell.Int32(40), Cell.Int64(1)),
        Vector(Cell.Int32(50), Cell.Int64(0)),
      ),
    )
    checked(
      "select b, count(distinct u) as c from events group by b order by b",
      List(
        Vector(binEmpty, Cell.Int64(1)),
        Vector(binA, Cell.Int64(1)),
        Vector(binB, Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(0)),
      ),
    )
    checked(
      "select b, count(u) as c from events group by b order by b",
      List(
        Vector(binEmpty, Cell.Int64(1)),
        Vector(binA, Cell.Int64(2)),
        Vector(binB, Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(0)),
      ),
    )
    checked(
      "select b, count(distinct b) as c from events group by b order by b",
      List(
        Vector(binEmpty, Cell.Int64(1)),
        Vector(binA, Cell.Int64(1)),
        Vector(binB, Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(0)),
      ),
    )
    checked(
      "select b, u, count(distinct tag) as c from events group by b, u order by b, u",
      List(
        Vector(binEmpty, cellU2, Cell.Int64(1)),
        Vector(binA, cellU1, Cell.Int64(2)),
        Vector(binB, cellU3, Cell.Int64(1)),
        Vector(Cell.Null, Cell.Null, Cell.Int64(1)),
      ),
    )
    duckRows(
      """WITH d(b, c) AS (VALUES
        |  (from_hex('010203'), 10),
        |  (from_hex(''), 20),
        |  (from_hex('010203'), 30),
        |  (from_hex('FF00'), 40),
        |  (NULL, 50)
        |)
        |SELECT hex(b), count(DISTINCT c) FROM d GROUP BY b ORDER BY b""".stripMargin,
    ) shouldBe Vector(
      Vector(Some(""), Some("1")),
      Vector(Some("010203"), Some("2")),
      Vector(Some("FF00"), Some("1")),
      Vector(None, Some("1")),
    )
  }

  "join keys on Binary and Uuid" should "match inner, left, and anti-join shapes, never matching nulls" in {
    checked(
      "select e.id, k.kid from events e join keys k on e.b = k.kb order by e.id, k.kid",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(3)),
        Vector(Cell.Int32(3), Cell.Int32(1)),
        Vector(Cell.Int32(4), Cell.Int32(2)),
      ),
    )
    checked(
      "select e.id, k.kid from events e join keys k on e.u = k.ku order by e.id, k.kid",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(3)),
        Vector(Cell.Int32(3), Cell.Int32(1)),
        Vector(Cell.Int32(4), Cell.Int32(2)),
      ),
    )
    checked(
      "select e.id, k.kid from events e left join keys k on e.b = k.kb order by e.id, k.kid",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(3)),
        Vector(Cell.Int32(3), Cell.Int32(1)),
        Vector(Cell.Int32(4), Cell.Int32(2)),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
    checked(
      "select e.id, k.kid from events e left join keys k on e.u = k.ku order by e.id, k.kid",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(3)),
        Vector(Cell.Int32(3), Cell.Int32(1)),
        Vector(Cell.Int32(4), Cell.Int32(2)),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
    checked(
      "select e.id from events e where not exists " +
        "(select 1 from keys k where k.kb = e.b) order by e.id",
      List(Vector(Cell.Int32(5))),
    )
    checked(
      "select e.id from events e where not exists " +
        "(select 1 from keys k where k.ku = e.u) order by e.id",
      List(Vector(Cell.Int32(5))),
    )
    checked(
      "select e.id from events e where e.b not in (select k.kb from keys k) order by e.id",
      List.empty,
    )
    checked(
      "select e.id from events e where e.u not in (select k.ku from keys k) order by e.id",
      List.empty,
    )
    checked(
      "select e.id from events e left join keys k on e.b = k.kb " +
        "where k.kid is null order by e.id",
      List(Vector(Cell.Int32(5))),
    )
    checked(
      "select e.id from events e left join keys k on e.b = k.kb " +
        "where e.id = 5 order by e.id",
      List(Vector(Cell.Int32(5))),
    )
    duckInts(
      """WITH e(id, b) AS (VALUES
        |  (1, from_hex('010203')),
        |  (2, from_hex('')),
        |  (3, from_hex('010203')),
        |  (4, from_hex('FF00')),
        |  (5, NULL)
        |),
        |k(kid, kb) AS (VALUES
        |  (1, from_hex('010203')),
        |  (2, from_hex('FF00')),
        |  (3, from_hex(''))
        |)
        |SELECT e.id, k.kid FROM e JOIN k ON e.b = k.kb ORDER BY e.id, k.kid""".stripMargin,
    ) shouldBe Vector(
      Vector(Some(1), Some(1)),
      Vector(Some(2), Some(3)),
      Vector(Some(3), Some(1)),
      Vector(Some(4), Some(2)),
    )
    duckInts(
      """WITH e(id, u) AS (VALUES
        |  (1, UUID '00000000-0000-0000-0000-000000000001'),
        |  (2, UUID '123e4567-e89b-12d3-a456-426614174000'),
        |  (3, UUID '00000000-0000-0000-0000-000000000001'),
        |  (4, UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff'),
        |  (5, NULL)
        |),
        |k(kid, ku) AS (VALUES
        |  (1, UUID '00000000-0000-0000-0000-000000000001'),
        |  (2, UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff'),
        |  (3, UUID '123e4567-e89b-12d3-a456-426614174000')
        |)
        |SELECT e.id FROM e WHERE NOT EXISTS (SELECT 1 FROM k WHERE k.ku = e.u)
        |ORDER BY e.id""".stripMargin,
    ) shouldBe Vector(Vector(Some(5)))
  }

  "window partition and order keys on Binary and Uuid" should "rank and count by value" in {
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
      "select id, count(u) over (partition by u order by id) as c from events order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(2)),
        Vector(Cell.Int32(4), Cell.Int64(1)),
        Vector(Cell.Int32(5), Cell.Int64(0)),
      ),
    )
    checked(
      "select id, sum(tag) over (partition by b order by tag) as s from events order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(10)),
        Vector(Cell.Int32(2), Cell.Int64(20)),
        Vector(Cell.Int32(3), Cell.Int64(40)),
        Vector(Cell.Int32(4), Cell.Int64(40)),
        Vector(Cell.Int32(5), Cell.Int64(50)),
      ),
    )
    duckInts(
      """WITH d(id, b) AS (VALUES
        |  (1, from_hex('010203')),
        |  (2, from_hex('')),
        |  (3, from_hex('010203')),
        |  (4, from_hex('FF00')),
        |  (5, NULL)
        |)
        |SELECT id, rank() OVER (ORDER BY b) AS rk FROM d ORDER BY id""".stripMargin,
    ) shouldBe Vector(
      Vector(Some(1), Some(2)),
      Vector(Some(2), Some(1)),
      Vector(Some(3), Some(2)),
      Vector(Some(4), Some(4)),
      Vector(Some(5), Some(5)),
    )
    duckInts(
      """WITH d(id, u) AS (VALUES
        |  (1, UUID '00000000-0000-0000-0000-000000000001'),
        |  (2, UUID '123e4567-e89b-12d3-a456-426614174000'),
        |  (3, UUID '00000000-0000-0000-0000-000000000001'),
        |  (4, UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff'),
        |  (5, NULL)
        |)
        |SELECT id, count(u) OVER (PARTITION BY u ORDER BY id) AS c FROM d ORDER BY id""".stripMargin,
    ) shouldBe Vector(
      Vector(Some(1), Some(1)),
      Vector(Some(2), Some(1)),
      Vector(Some(3), Some(2)),
      Vector(Some(4), Some(1)),
      Vector(Some(5), Some(0)),
    )
  }

end TestSqlBinaryUuidKeys
