package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.{SqlBatch, SqlQueryCheck}

/**
 * SQL `LEFT [OUTER] JOIN`, `EXISTS`, `NOT EXISTS`, `IN`, and `NOT IN` across every supported
 * join-key kind: Int32, Int64, Decimal(9,2), Decimal(18,4), Date, Timestamp, and Time.
 *
 * Fixtures use three partitions on the left and two on the right. Every query checks optimize on,
 * optimize off, and the row path; Int32, Int64, and Decimal also compare with DuckDB. A null left
 * key drops the row on a left join, a null right key never matches, and a null right payload stays
 * null on a matched row, distinct from an unmatched row. `NOT IN` with a null inner key returns no
 * rows, and a null outer key matches neither `IN` nor `NOT IN` against a non-empty subquery.
 */
class TestSqlLeftJoinAntiJoinKeyKinds extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private final case class KeyFixture(
      name: String,
      duckOracle: Boolean,
      left: Dataset[Row],
      right: Dataset[Row],
      rightClean: Dataset[Row],
      emptyRight: Dataset[Row],
      keyA: Cell,
      keyB: Cell,
      keyC: Cell,
  ):
    def tables: Map[String, Dataset[Row]] =
      Map("l" -> left, "r" -> right)

    def cleanTables: Map[String, Dataset[Row]] =
      Map("l" -> left, "r" -> rightClean)

    def emptyTables: Map[String, Dataset[Row]] =
      Map("l" -> left, "r" -> emptyRight)

  private def fixture(
      name: String,
      duckOracle: Boolean,
      leftKey: WideInput,
      rightKey: WideInput,
      cleanKey: WideInput,
      emptyKey: WideInput,
      keyA: Cell,
      keyB: Cell,
      keyC: Cell,
  ): KeyFixture =
    val left = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("lid", Array(1, 2, 3, 4, 5)),
        leftKey,
        WideInput.ints("lv", Array(10, 11, 20, 30, 0)),
      ),
      3,
    )
    val right = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("rn", Array(1, 2, 3, 4)),
        rightKey,
        WideInput.nullableInts("rv", Array(100, 0, 200, 300), Array(true, false, true, true)),
      ),
      2,
    )
    val rightClean = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("rn", Array(1, 2, 3)),
        cleanKey,
        WideInput.nullableInts("rv", Array(100, 0, 200), Array(true, false, true)),
      ),
      2,
    )
    val emptyRight = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("rn", Array.empty[Int]),
        emptyKey,
        WideInput.nullableInts("rv", Array.empty[Int], Array.empty[Boolean]),
      ),
      2,
    )
    KeyFixture(
      name,
      duckOracle,
      left,
      right,
      rightClean,
      emptyRight,
      keyA,
      keyB,
      keyC,
    )

  private val int32 = fixture(
    "Int32",
    duckOracle = true,
    WideInput.nullableInts("k", Array(1, 1, 2, 3, 0), Array(true, true, true, true, false)),
    WideInput.nullableInts("k", Array(1, 1, 4, 0), Array(true, true, true, false)),
    WideInput.ints("k", Array(1, 1, 4)),
    WideInput.ints("k", Array.empty[Int]),
    Cell.Int32(1),
    Cell.Int32(2),
    Cell.Int32(3),
  )

  private val int64 = fixture(
    "Int64",
    duckOracle = true,
    WideInput.nullableLongs(
      "k",
      Array(1L, 1L, 2L, 3L, 0L),
      Array(true, true, true, true, false),
    ),
    WideInput.nullableLongs("k", Array(1L, 1L, 4L, 0L), Array(true, true, true, false)),
    WideInput.longs("k", Array(1L, 1L, 4L)),
    WideInput.longs("k", Array.empty[Long]),
    Cell.Int64(1L),
    Cell.Int64(2L),
    Cell.Int64(3L),
  )

  private val dec9 = fixture(
    "Decimal(9,2)",
    duckOracle = true,
    WideInput.nullableDecimals(
      "k",
      9,
      2,
      Array(-150L, -150L, 0L, 250L, 0L),
      Array(true, true, true, true, false),
    ),
    WideInput.nullableDecimals(
      "k",
      9,
      2,
      Array(-150L, -150L, 500L, 0L),
      Array(true, true, true, false),
    ),
    WideInput.decimals("k", 9, 2, Array(-150L, -150L, 500L)),
    WideInput.decimals("k", 9, 2, Array.empty[Long]),
    Cell.Decimal(9, 2, -150L),
    Cell.Decimal(9, 2, 0L),
    Cell.Decimal(9, 2, 250L),
  )

  private val dec18 = fixture(
    "Decimal(18,4)",
    duckOracle = true,
    WideInput.nullableDecimals(
      "k",
      18,
      4,
      Array(-123456789L, -123456789L, 0L, 99999999L, 0L),
      Array(true, true, true, true, false),
    ),
    WideInput.nullableDecimals(
      "k",
      18,
      4,
      Array(-123456789L, -123456789L, 50000000L, 0L),
      Array(true, true, true, false),
    ),
    WideInput.decimals("k", 18, 4, Array(-123456789L, -123456789L, 50000000L)),
    WideInput.decimals("k", 18, 4, Array.empty[Long]),
    Cell.Decimal(18, 4, -123456789L),
    Cell.Decimal(18, 4, 0L),
    Cell.Decimal(18, 4, 99999999L),
  )

  private val date = fixture(
    "Date",
    duckOracle = false,
    WideInput.nullableDates("k", Array(-2, -2, 5, 0, 0), Array(true, true, true, true, false)),
    WideInput.nullableDates("k", Array(-2, -2, 7, 0), Array(true, true, true, false)),
    WideInput.dates("k", Array(-2, -2, 7)),
    WideInput.dates("k", Array.empty[Int]),
    Cell.Date(-2),
    Cell.Date(5),
    Cell.Date(0),
  )

  private val timestamp = fixture(
    "Timestamp",
    duckOracle = false,
    WideInput.nullableTimestamps(
      "k",
      Array(-4L, -4L, 8L, 0L, 0L),
      Array(true, true, true, true, false),
    ),
    WideInput.nullableTimestamps("k", Array(-4L, -4L, 9L, 0L), Array(true, true, true, false)),
    WideInput.timestamps("k", Array(-4L, -4L, 9L)),
    WideInput.timestamps("k", Array.empty[Long]),
    Cell.Timestamp(-4L),
    Cell.Timestamp(8L),
    Cell.Timestamp(0L),
  )

  private val time = fixture(
    "Time",
    duckOracle = false,
    WideInput.nullableTimes(
      "k",
      Array(0L, 0L, 43_200_000_000L, 86_399_999_999L, 0L),
      Array(true, true, true, true, false),
    ),
    WideInput.nullableTimes(
      "k",
      Array(0L, 0L, 3_723_000_000L, 0L),
      Array(true, true, true, false),
    ),
    WideInput.times("k", Array(0L, 0L, 3_723_000_000L)),
    WideInput.times("k", Array.empty[Long]),
    Cell.Time(0L),
    Cell.Time(43_200_000_000L),
    Cell.Time(86_399_999_999L),
  )

  private val fixtures: Vector[KeyFixture] =
    Vector(int32, int64, dec9, dec18, date, timestamp, time)

  private val fourMatches: List[Vector[Cell]] = List(
    Vector(Cell.Int32(1), Cell.Int32(1)),
    Vector(Cell.Int32(1), Cell.Int32(2)),
    Vector(Cell.Int32(2), Cell.Int32(1)),
    Vector(Cell.Int32(2), Cell.Int32(2)),
  )

  private def checked(
      f: KeyFixture,
      sql: String,
      tables: Map[String, Dataset[Row]],
      expected: List[Vector[Cell]],
      oracle: Boolean = true,
  ): Unit =
    withClue(f.name) {
      val (rows, _) =
        if oracle && f.duckOracle then duckPaths(sql, tables) else samePaths(sql, tables)
      rows shouldBe expected
    }

  private def basicsExpected(f: KeyFixture): List[Vector[Cell]] =
    List(
      Vector(Cell.Int32(1), f.keyA, Cell.Int32(10), Cell.Int32(1), Cell.Int32(100)),
      Vector(Cell.Int32(1), f.keyA, Cell.Int32(10), Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(2), f.keyA, Cell.Int32(11), Cell.Int32(1), Cell.Int32(100)),
      Vector(Cell.Int32(2), f.keyA, Cell.Int32(11), Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), f.keyB, Cell.Int32(20), Cell.Null, Cell.Null),
      Vector(Cell.Int32(4), f.keyC, Cell.Int32(30), Cell.Null, Cell.Null),
      Vector(Cell.Int32(5), Cell.Null, Cell.Int32(0), Cell.Null, Cell.Null),
    )

  private def emptyExpected(f: KeyFixture): List[Vector[Cell]] =
    List(
      Vector(Cell.Int32(1), f.keyA, Cell.Int32(10), Cell.Null, Cell.Null),
      Vector(Cell.Int32(2), f.keyA, Cell.Int32(11), Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), f.keyB, Cell.Int32(20), Cell.Null, Cell.Null),
      Vector(Cell.Int32(4), f.keyC, Cell.Int32(30), Cell.Null, Cell.Null),
      Vector(Cell.Int32(5), Cell.Null, Cell.Int32(0), Cell.Null, Cell.Null),
    )

  "a left join" should "match, repeat, keep unmatched rows, keep null keys, and keep null payloads" in {
    fixtures.foreach { f =>
      val base = "select l.lid, l.k, l.lv, r.rn, r.rv from l "
      val tail = " on l.k = r.k order by l.lid, r.rn"
      checked(
        f,
        base + "left join r" + tail,
        f.tables,
        basicsExpected(f),
        oracle = false,
      )
      checked(
        f,
        base + "left outer join r" + tail,
        f.tables,
        basicsExpected(f),
        oracle = false,
      )
      checked(
        f,
        base + "left join r" + tail.replace("order", "where l.lid <> 5 order"),
        f.tables,
        basicsExpected(f).filterNot(_.headOption.contains(Cell.Int32(5))),
      )
      checked(
        f,
        base + "left join r" + tail,
        f.emptyTables,
        emptyExpected(f),
        oracle = false,
      )
      checked(
        f,
        base + "left join r" + tail.replace("order", "where l.lid <> 5 order"),
        f.emptyTables,
        emptyExpected(f).filterNot(_.headOption.contains(Cell.Int32(5))),
      )
    }
  }

  "a left join on null keys" should "keep a null left key unmatched and never match a null right key" in {
    fixtures.foreach { f =>
      checked(
        f,
        "select l.lid, r.rn from l left join r on l.k = r.k where l.lid = 5 order by l.lid",
        f.tables,
        List(Vector(Cell.Int32(5), Cell.Null)),
      )
      checked(
        f,
        "select l.lid from l left join r on l.k = r.k where r.rn = 4 order by l.lid",
        f.tables,
        List.empty[Vector[Cell]],
      )
    }
  }

  "a left join null payload" should "stay distinct from an unmatched row" in {
    fixtures.foreach { f =>
      checked(
        f,
        "select l.lid from l left join r on l.k = r.k " +
          "where l.lid <> 5 and r.rn is null order by l.lid",
        f.tables,
        List(Vector(Cell.Int32(3)), Vector(Cell.Int32(4))),
      )
      checked(
        f,
        "select l.lid, r.rn from l left join r on l.k = r.k " +
          "where l.lid <> 5 and r.rv is null order by l.lid, r.rn",
        f.tables,
        List(
          Vector(Cell.Int32(1), Cell.Int32(2)),
          Vector(Cell.Int32(2), Cell.Int32(2)),
          Vector(Cell.Int32(3), Cell.Null),
          Vector(Cell.Int32(4), Cell.Null),
        ),
      )
    }
  }

  "left join edge keys" should "keep negative decimals, pre-epoch values, midnight, and end of day" in {
    checked(
      dec9,
      "select l.lid, r.rn from l left join r on l.k = r.k where l.k < 0 order by l.lid, r.rn",
      dec9.tables,
      fourMatches,
    )
    checked(
      date,
      "select l.lid, r.rn from l left join r on l.k = r.k where l.k = '1969-12-30' " +
        "order by l.lid, r.rn",
      date.tables,
      fourMatches,
    )
    checked(
      timestamp,
      "select l.lid, r.rn from l left join r on l.k = r.k " +
        "where l.k = '1969-12-31T23:59:59.999996' order by l.lid, r.rn",
      timestamp.tables,
      fourMatches,
    )
    checked(
      time,
      "select l.lid, r.rn from l left join r on l.k = r.k where l.k = '00:00:00' " +
        "order by l.lid, r.rn",
      time.tables,
      fourMatches,
    )
    checked(
      time,
      "select l.lid, r.rn from l left join r on l.k = r.k where l.k = '23:59:59.999999' " +
        "order by l.lid, r.rn",
      time.tables,
      List(Vector(Cell.Int32(4), Cell.Null)),
    )
  }

  "left join ON and WHERE filters" should "keep unmatched left rows and filter either side" in {
    fixtures.foreach { f =>
      checked(
        f,
        "select l.lid, r.rn from l left join r on l.k = r.k and r.rn < 2 " +
          "where l.lid <> 5 order by l.lid, r.rn",
        f.tables,
        List(
          Vector(Cell.Int32(1), Cell.Int32(1)),
          Vector(Cell.Int32(2), Cell.Int32(1)),
          Vector(Cell.Int32(3), Cell.Null),
          Vector(Cell.Int32(4), Cell.Null),
        ),
      )
      checked(
        f,
        "select l.lid, r.rn from l left join r on l.k = r.k where l.lid in (1, 3) " +
          "order by l.lid, r.rn",
        f.tables,
        List(
          Vector(Cell.Int32(1), Cell.Int32(1)),
          Vector(Cell.Int32(1), Cell.Int32(2)),
          Vector(Cell.Int32(3), Cell.Null),
        ),
      )
      checked(
        f,
        "select l.lid, r.rn from l left join r on l.k = r.k where r.rn = 1 " +
          "order by l.lid, r.rn",
        f.tables,
        List(
          Vector(Cell.Int32(1), Cell.Int32(1)),
          Vector(Cell.Int32(2), Cell.Int32(1)),
        ),
      )
    }
  }

  "a left join then group by" should "count only matches and aggregate joined rows" in {
    fixtures.foreach { f =>
      checked(
        f,
        "select l.lid, count(r.rn) as c from l left join r on l.k = r.k " +
          "where l.lid <> 5 group by l.lid order by l.lid",
        f.tables,
        List(
          Vector(Cell.Int32(1), Cell.Int64(2L)),
          Vector(Cell.Int32(2), Cell.Int64(2L)),
          Vector(Cell.Int32(3), Cell.Int64(0L)),
          Vector(Cell.Int32(4), Cell.Int64(0L)),
        ),
      )
      checked(
        f,
        "select sum(r.rv) as s, min(r.rv) as lo, max(r.rv) as hi " +
          "from l left join r on l.k = r.k where l.lid <> 5",
        f.tables,
        List(Vector(Cell.Int64(200L), Cell.Int32(100), Cell.Int32(100))),
      )
    }
  }

  // Standard SQL keeps a null outer key on NOT EXISTS: the correlated equality is unknown, so
  // the subquery is empty and NOT EXISTS is true. DuckDB agrees for the oracle kinds.
  "correlated exists and not exists" should "match each key kind and keep unmatched rows once" in {
    fixtures.foreach { f =>
      checked(
        f,
        "select l.lid from l where exists (select 1 from r where r.k = l.k) order by l.lid",
        f.tables,
        List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2))),
      )
      checked(
        f,
        "select l.lid from l where not exists (select 1 from r where r.k = l.k) " +
          "order by l.lid",
        f.tables,
        List(Vector(Cell.Int32(3)), Vector(Cell.Int32(4)), Vector(Cell.Int32(5))),
      )
      checked(
        f,
        "select l.lid from l where l.lid <> 5 and not exists " +
          "(select 1 from r where r.k = l.k) order by l.lid",
        f.tables,
        List(Vector(Cell.Int32(3)), Vector(Cell.Int32(4))),
      )
    }
  }

  "IN and NOT IN subqueries" should "follow three-valued null rules for each key kind" in {
    fixtures.foreach { f =>
      checked(
        f,
        "select l.lid from l where l.k in (select k from r) order by l.lid",
        f.tables,
        List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2))),
      )
      checked(
        f,
        "select l.lid from l where l.k not in (select k from r) order by l.lid",
        f.tables,
        List.empty[Vector[Cell]],
      )
      checked(
        f,
        "select l.lid from l where l.k in (select k from r) order by l.lid",
        f.cleanTables,
        List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2))),
      )
      checked(
        f,
        "select l.lid from l where l.k not in (select k from r) order by l.lid",
        f.cleanTables,
        List(Vector(Cell.Int32(3)), Vector(Cell.Int32(4))),
      )
    }
  }

  "right and full outer joins" should "be refused by name" in {
    refused(
      "select l.lid from l right join r on l.k = r.k",
      "JOIN is not supported",
      int32.tables,
    )
    refused(
      "select l.lid from l full outer join r on l.k = r.k",
      "JOIN is not supported",
      int32.tables,
    )
  }

  private def refusedKey(table: Dataset[Row], found: String): Unit =
    val tables = Map("l" -> table, "r" -> table)
    refused(
      "select l.k from l left join r on l.k = r.k",
      "a join key must be an int",
      tables,
    )
    refused("select l.k from l left join r on l.k = r.k", found, tables)

  "a left join on an unsupported key kind" should "refuse Bool and Utf8 and run Binary and Uuid" in {
    refusedKey(
      DatasetPlans.ofColumns(Vector(WideInput.bools("k", Array(true, false))), 2),
      "found Bool and Bool",
    )
    refusedKey(
      DatasetPlans.ofColumns(Vector(WideInput.strings("k", Array("a", "b"))), 2),
      "found Utf8 and Utf8",
    )
    val binaryKey = BinaryBytes(Array[Byte](1))
    val binaryTable = DatasetPlans.ofColumns(
      Vector(WideInput.binaries("k", Array(binaryKey, BinaryBytes.empty))),
      2,
    )
    samePaths(
      "select l.k from l left join r on l.k = r.k",
      Map("l" -> binaryTable, "r" -> binaryTable),
    )._1.toSet shouldBe Set(Vector(Cell.Binary(binaryKey)), Vector(Cell.Binary(BinaryBytes.empty)))
    val uuidTable = DatasetPlans.ofColumns(
      Vector(WideInput.uuids("k", Array(1L, 2L), Array(3L, 4L))),
      2,
    )
    samePaths(
      "select l.k from l left join r on l.k = r.k",
      Map("l" -> uuidTable, "r" -> uuidTable),
    )._1.toSet shouldBe Set(Vector(Cell.Uuid(1L, 3L)), Vector(Cell.Uuid(2L, 4L)))
  }

end TestSqlLeftJoinAntiJoinKeyKinds
