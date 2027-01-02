package com.ewoodbury.scarlet.execution

import java.nio.file.Files
import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Any join order returns the written rows and columns. */
final class TestJoinGraph extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, rows: Int, kind: ColumnKind)(next: Int => Cell): WideInput =
    WideInput.ofCells(ColumnField(name, kind), Vector.tabulate(rows)(next))

  /**
   * `fact` references two dimensions and a compound key. Every key column has nulls and misses.
   */
  private def tables(seed: Int): Map[String, Dataset[Row]] =
    val random = new scala.util.Random(seed)
    def key(bound: Int): Int => Cell = _ =>
      if random.nextInt(12) == 0 then Cell.Null else Cell.Int32(random.nextInt(bound))
    def word(row: Int): Cell = if row % 6 == 5 then Cell.Null else Cell.Utf8("w" + (row % 4))
    def data(columns: WideInput*): Dataset[Row] = DatasetPlans.ofColumns(columns.toVector, 3)
    Map(
      "fact" -> data(
        input("f_a", 700, ColumnKind.Int32)(key(40)),
        input("f_b", 700, ColumnKind.Int32)(key(25)),
        input("f_o", 700, ColumnKind.Int32)(key(120)),
        input("f_v", 700, ColumnKind.Int32)(row => Cell.Int32(row % 97)),
      ),
      "da" -> data(
        input("a_id", 38, ColumnKind.Int32)(row =>
          if row == 7 then Cell.Null else Cell.Int32(row),
        ),
        input("a_n", 38, ColumnKind.Int32)(key(5)),
        input("a_w", 38, ColumnKind.Utf8)(word),
      ),
      "db" -> data(
        input("b_id", 24, ColumnKind.Int32)(Cell.Int32(_)),
        input("b_n", 24, ColumnKind.Int32)(key(5)),
        input("b_w", 24, ColumnKind.Utf8)(row => word(row + 1)),
      ),
      "pair" -> data(
        input("p_a", 300, ColumnKind.Int32)(key(40)),
        input("p_b", 300, ColumnKind.Int32)(key(25)),
        input("p_c", 300, ColumnKind.Int32)(row => Cell.Int32(row % 11)),
      ),
      "ord" -> data(
        input("o_id", 110, ColumnKind.Int32)(Cell.Int32(_)),
        input("o_n", 110, ColumnKind.Int32)(key(5)),
      ),
      "nat" -> data(
        input("n_id", 5, ColumnKind.Int32)(Cell.Int32(_)),
        input("n_w", 5, ColumnKind.Utf8)(row => Cell.Utf8("w" + row)),
      ),
    )

  private val queries = Vector(
    // One class of three equal columns, so `nat` can join any of them.
    """select n_w, count(*) as c, sum(f_v) as v from fact, da, db, nat
      |where f_a = a_id and f_b = b_id and a_n = b_n and b_n = n_id
      |group by n_w order by n_w""".stripMargin,
    // A compound key, which joins on one part and checks the other.
    """select f_a, f_b, count(*) as c, sum(p_c) as s from fact, da, db, pair
      |where f_a = a_id and f_b = b_id and p_a = f_a and p_b = f_b and a_w = 'w1'
      |group by f_a, f_b order by f_a, f_b""".stripMargin,
    // An OR across two inputs says something about each.
    """select a_w, b_w, count(*) as c from fact, da, db, ord
      |where f_a = a_id and f_b = b_id and f_o = o_id
      |and ((a_w = 'w1' and b_w = 'w2') or (a_w = 'w2' and b_w = 'w1' and o_n > 1))
      |group by a_w, b_w order by a_w, b_w""".stripMargin,
    // The same table twice.
    """select l, r, sum(v) as v from (
      |  select x.n_w as l, y.n_w as r, f_v as v from fact, da, db, nat x, nat y
      |  where f_a = a_id and f_b = b_id and a_n = x.n_id and b_n = y.n_id and x.n_w <> y.n_w) q
      |group by l, r order by l, r""".stripMargin,
    // A grouped input that keeps few rows.
    """select f_o, count(*) as c from da, fact, ord
      |where f_a = a_id and f_o = o_id
      |and f_o in (select f_o from fact group by f_o having sum(f_v) > 350)
      |group by f_o order by f_o""".stripMargin,
    // A computed column between and above the joins.
    """select w, sum(t) as s from (
      |  select a_w as w, f_v * (1 + p_c) as t, f_b as b from fact, da, pair
      |  where f_a = a_id and p_a = a_id and f_v < p_c + 60) q, db
      |where b = b_id group by w order by w""".stripMargin,
    // Nothing matches.
    """select count(*) as c, sum(f_v) as v from fact, da, ord
      |where f_a = a_id and f_o = o_id and a_n = 77""".stripMargin,
  )

  for (seed, at) <- Vector(3, 17, 40).zipWithIndex do
    s"A join graph over random tables $at" should "match DuckDB in any order" in {
      val input = tables(seed)
      queries.foreach(sql => withClue(sql)(duckPaths(sql, input)))
    }

  "More inputs than the full search covers" should "match DuckDB" in {
    // The second key of `pair` and of `y` is what keeps the rows few.
    val dims = Vector("da", "db", "nat").flatMap(name => Vector.tabulate(3)(n => s"$name $name$n"))
    val keys = Vector("da", "db").flatMap { name =>
      val id = if name == "da" then "a" else "b"
      Vector.tabulate(3)(n => s"$name$n.${id}_id = fact.f_$id")
    } ++ Vector("da0.a_n = nat0.n_id", "db1.b_n = nat1.n_id", "da2.a_n = nat2.n_id")
    val from = (Vector("fact", "fact y", "pair", "ord") ++ dims).mkString(", ")
    val where = (keys ++ Vector(
      "y.f_o = fact.f_o",
      "y.f_a = fact.f_a",
      "p_a = fact.f_a",
      "p_b = fact.f_b",
      "o_id = fact.f_o",
      "nat0.n_w <> nat1.n_w",
      "fact.f_v < y.f_v + 90",
    )).mkString(" and ")
    Vector(3, 17).foreach { seed =>
      val input = tables(seed)
      Vector(
        s"select nat0.n_w as l, count(*) as c, sum(p_c + y.f_v) as v from $from where $where group by nat0.n_w order by l",
        s"select nat1.n_w as l, da1.a_w as r, count(*) as c from $from where $where and da0.a_n = 2 group by nat1.n_w, da1.a_w order by l, r",
        s"select count(*) as c, sum(p_c) as v from $from where $where and da0.a_n = 77",
      ).foreach(sql => withClue(sql)(duckPaths(sql, input)))
    }
  }

  "A join on two keys" should "be priced by the rows that match on both" in {
    // Each item is in stock on every day, and a sale is compared with the days of its own week.
    // The ranges in the footers say how many items, days and weeks there are.
    val queries = Vector(
      "stock" -> """SELECT CAST(i % 1000 AS INT) AS s_item, CAST(i // 1000 AS INT) AS s_day,
        |CAST(i % 13 AS INT) AS s_left FROM range(140000) t(i)""".stripMargin,
      "sale" -> """SELECT CAST(i * 7 % 1000 AS INT) AS a_item, CAST(i % 20 AS INT) AS a_week
        |FROM range(400) t(i)""".stripMargin,
      "day" -> "SELECT CAST(i AS INT) AS d_day, CAST(i // 7 AS INT) AS d_week FROM range(140) t(i)",
    )
    val names = Map(
      "stock" -> Vector("s_item", "s_day", "s_left"),
      "sale" -> Vector("a_item", "a_week"),
      "day" -> Vector("d_day", "d_week"),
    )
    val sql = """select s_left, count(*) as c from stock, sale, day
                |where s_item = a_item and s_day = d_day and d_week = a_week
                |group by s_left order by s_left""".stripMargin
    EngineConfig.set(base.copy(columnarExecution = true))
    val dir = Files.createTempDirectory("join-graph")
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      val data = queries.map { (name, query) =>
        val path = dir.resolve(s"$name.parquet")
        val _ = statement.execute(s"COPY ($query) TO '$path' (FORMAT PARQUET)")
        val _ = statement.execute(s"CREATE VIEW $name AS SELECT * FROM read_parquet('$path')")
        val fields = names(name).map(ColumnField(_, ColumnKind.Int32))
        name -> Dataset.fromSource(ParquetReader.source(path, fields))
      }.toMap
      val result = Sql.run(sql, data) match
        case QueryResult.Rows(rows) => rows
        case QueryResult.Value(_, _) => fail("expected rows")
      val expected = statement.executeQuery(sql)
      val rows = Iterator
        .continually(expected)
        .takeWhile(_.next())
        .map(row => Vector(Cell.Int32(row.getInt(1)), Cell.Int64(row.getLong(2))))
        .toList
      result.collect().toList.map(_.cells) shouldBe rows
      // The first join is the one of the sales and the days: two columns and two, less one key.
      TableScanRun.withBound(result.plan) { bound =>
        PhysicalPlanner.lower(bound).flatMap(narrowestJoin) shouldBe Some(3)
      }
    finally
      connection.close()
      queries.foreach((name, _) => Files.deleteIfExists(dir.resolve(s"$name.parquet")))
      Files.delete(dir)
  }

  /** The columns of the narrowest join that has no join below it. */
  private def narrowestJoin(op: PhysicalOp): Option[Int] =
    op.children
      .flatMap(narrowestJoin)
      .minOption
      .orElse(op match
        case PhysicalOp.WideJoin(_, _, _, _, _, _) => WideLowering.fieldsOf(op).map(_.size)
        case _ => None)

  "A filter that can throw" should "not see a row an earlier join drops" in {
    def ints(columns: (String, Array[Int])*): Dataset[Row] =
      DatasetPlans.ofColumns(columns.map(WideInput.ints(_, _)).toVector, 1)
    // Key 9 overflows when it is doubled. Only `b` has it, and the join with `a` drops it.
    val a = ints("k" -> Array(1, 2, 3, 4), "v" -> Array(1, 1, 1, 1))
    val b = ints("k" -> Array(1, 2, 9), "big" -> Array(10, 20, Int.MaxValue))
    val c = ints("k" -> Array(1, 2, 3, 4, 5, 6), "w" -> Array(1, 2, 3, 4, 5, 6))
    val joined = a
      .joinColumns(b, 0, 0)
      .compute(ColumnExpr.Add(2, 2), "twice")
      .filterColumn(3, ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(25)))
      .joinColumns(c, 0, 0)
    Vector(true, false).foreach { columnar =>
      EngineConfig.set(base.copy(columnarExecution = columnar))
      joined.collect().toList.map(_.cells) shouldBe List(
        Vector(2, 1, 20, 40, 2).map(Cell.Int32(_)),
      )
    }
  }
