package com.ewoodbury.scarlet.execution

import java.io.{BufferedReader, InputStreamReader}
import java.nio.charset.StandardCharsets

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Everyday SQL (1604): 250 short queries, each in its own file under `everyday-sql/`, run against
 * DuckDB and compared row for row. A query is `agrees`, `refused`, or `differs`; `differs` and any
 * raw exception fail the build. A query on the refused list that now runs passes when its answer
 * matches DuckDB and fails on a wrong answer; the list pins the refusals that remain, and a query
 * that agrees should be removed from it. Query files carry a one-line `-- source` comment and were
 * written from the blind `a*` shapes and public documentation examples, not from the Scarlet code.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.Var",
    "org.wartremover.warts.While",
    "org.wartremover.warts.Nothing",
  ),
)
class TestEverydaySql1604 extends AnyFlatSpec with Matchers with SqlBatch with SqlQueryCheck:

  private val batch = 3

  private def ordersSchema: Vector[WideInput] =
    Vector(
      WideInput.ints("o_orderkey", Array.tabulate(24)(identity)),
      WideInput.ints("o_custkey", Array.tabulate(24)(r => (r * 7) % 12)),
      WideInput.dates("o_orderdate", Array.tabulate(24)(r => 9131 + r)),
      WideInput.nullableDoubles(
        "o_totalprice",
        Array.tabulate(24)(r => 100.0 + r * 13.5),
        Array.tabulate(24)(_ % 9 != 4),
      ),
      WideInput.nullableStrings(
        "o_clerk",
        Array.tabulate(24)(r => s"Clerk${r % 4}"),
        Array.tabulate(24)(_ % 11 != 6),
      ),
      WideInput.ints("o_shippriority", Array.tabulate(24)(r => r % 3)),
    )

  private def emptyOrders: Map[String, Dataset[Row]] =
    Map(
      "orders_empty" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("o_orderkey", Array.emptyIntArray),
          WideInput.ints("o_custkey", Array.emptyIntArray),
          WideInput.dates("o_orderdate", Array.emptyIntArray),
          WideInput
            .nullableDoubles("o_totalprice", Array.emptyDoubleArray, Array.emptyBooleanArray),
          WideInput.nullableStrings("o_clerk", Array.empty, Array.emptyBooleanArray),
          WideInput.ints("o_shippriority", Array.emptyIntArray),
        ),
        batch,
      ),
    )

  private val tables: Map[String, Dataset[Row]] = Map(
    "nation" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("n_nationkey", Array.tabulate(25)(identity)),
        WideInput.strings("n_name", Array.tabulate(25)(r => s"NATION${f"$r%02d"}")),
        WideInput.ints("n_regionkey", Array.tabulate(25)(_ % 5)),
        WideInput.strings("n_comment", Array.tabulate(25)(r => s"comment $r")),
      ),
      batch,
    ),
    "region" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("r_regionkey", Array.tabulate(5)(identity)),
        WideInput
          .strings("r_name", Array("AFRICA", "ASIA", "EUROPE", "MIDDLE EAST", "NORTH AMERICA")),
        WideInput.strings("r_comment", Array.tabulate(5)(r => s"region $r")),
      ),
      batch,
    ),
    "orders" -> DatasetPlans.ofColumns(ordersSchema, batch),
    "customer" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("c_custkey", Array.tabulate(12)(identity)),
        WideInput.strings("c_name", Array.tabulate(12)(r => s"CUSTOMER${f"$r%02d"}")),
        WideInput.ints("c_nationkey", Array.tabulate(12)(r => (r * 3) % 25)),
        WideInput.nullableDoubles(
          "c_acctbal",
          Array.tabulate(12)(r => 1000.0 + r * 111.0),
          Array.tabulate(12)(_ % 5 != 2),
        ),
      ),
      batch,
    ),
    "supplier" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("s_suppkey", Array.tabulate(8)(r => r * 10)),
        WideInput.ints("s_nationkey", Array.tabulate(8)(r => r * 3)),
        WideInput.nullableDoubles(
          "s_acctbal",
          Array.tabulate(8)(r => 9000.0 + r * 100.0),
          Array.tabulate(8)(_ % 4 != 1),
        ),
      ),
      batch,
    ),
    "lineitem" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("l_orderkey", Array.tabulate(16)(r => r % 24)),
        WideInput.longs("l_partkey", Array.tabulate(16)(r => (r * 11).toLong)),
        WideInput.longs("l_suppkey", Array.tabulate(16)(r => (r % 8) * 10L)),
        WideInput.ints("l_quantity", Array.tabulate(16)(r => 1 + (r * 7) % 50)),
        WideInput
          .strings("l_shipmode", Array.tabulate(16)(r => if r % 2 == 0 then "AIR" else "SHIP")),
        WideInput.nullableDoubles(
          "l_extendedprice",
          Array.tabulate(16)(r => 50.0 + r * 9.5),
          Array.tabulate(16)(_ % 6 != 3),
        ),
      ),
      batch,
    ),
    "partsupp" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.longs("ps_partkey", Array.tabulate(8)(r => (r * 11).toLong)),
        WideInput.longs("ps_suppkey", Array.tabulate(8)(r => (r % 8) * 10L)),
        WideInput.longs("ps_availqty", Array.tabulate(8)(r => (100 + r * 25).toLong)),
        WideInput.doubles("ps_supplycost", Array.tabulate(8)(r => 10.0 + r * 3.25)),
      ),
      batch,
    ),
    "events" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.longs("event_id", Array.tabulate(32769)(_.toLong)),
        WideInput.longs("user_id", Array.tabulate(32769)(r => (r % 1000).toLong)),
        WideInput.timestamps(
          "event_time",
          Array.tabulate(32769)(r => 1372627200000000L + r.toLong * 60000000L),
        ),
        WideInput.dates("event_date", Array.tabulate(32769)(r => 19000 + (r % 30))),
        WideInput.nullableDoubles(
          "amount",
          Array.tabulate(32769)(r => (r % 100) + 0.5),
          Array.tabulate(32769)(_ % 7 != 0),
        ),
        WideInput.nullableStrings(
          "label",
          Array.tabulate(32769)(r => Array("click", "view", "buy", "scroll")(r % 4)),
          Array.tabulate(32769)(_ % 11 != 5),
        ),
        WideInput.nullableBools(
          "flag",
          Array.tabulate(32769)(r => r % 3 == 0),
          Array.tabulate(32769)(_ % 13 != 7),
        ),
      ),
      32768,
    ),
  ) ++ emptyOrders

  private def resourceText(name: String): String =
    Option(getClass.getClassLoader.getResourceAsStream(name)).fold(
      throw new IllegalStateException(s"missing resource $name"),
    ) { stream =>
      val reader = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8))
      try
        val lines = new scala.collection.mutable.ArrayBuffer[String]()
        var line = reader.readLine()
        while line != null do
          lines += line
          line = reader.readLine()
        lines.mkString("\n")
      finally reader.close()
    }

  private def queryNames: Vector[String] =
    val stream = Option(getClass.getClassLoader.getResourceAsStream("everyday-sql/index.txt"))
      .getOrElse(throw new IllegalStateException("missing everyday-sql/index.txt"))
    val reader = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8))
    try
      val names = new scala.collection.mutable.ArrayBuffer[String]()
      var line = reader.readLine()
      while line != null do
        if line.trim.nonEmpty then names += line.trim
        line = reader.readLine()
      names.toVector
    finally reader.close()

  private def refusedNames: Set[String] =
    resourceText("everyday-sql/everyday-refused.txt")
      .split("\n")
      .map(_.trim)
      .filter(_.nonEmpty)
      .filterNot(_.startsWith("#"))
      .toSet

  private final class PathMismatch(message: String) extends RuntimeException(message)

  /**
   * The columnar path (optimize on) and the row path agree. A single `count(*)` comes back as a
   * [[QueryResult.Value]], not rows; normalize it to one row so it compares like any other.
   */
  private def runPaths(sql: String): List[Vector[Cell]] =
    def once(optimize: Boolean, columnar: Boolean): List[Vector[Cell]] =
      val saved = EngineConfig.get
      EngineConfig.set(EngineConfig.get.copy(optimize = optimize, columnarExecution = columnar))
      try
        Sql.run(sql, tables) match
          case QueryResult.Rows(result) => result.collect().toList.map(_.cells)
          case QueryResult.Value(Some(value), _) => List(Vector(Cell.Int64(value)))
          case QueryResult.Value(None, _) => List(Vector(Cell.Null))
      finally EngineConfig.set(saved)
    val on = once(optimize = true, columnar = true)
    val row = once(optimize = true, columnar = false)
    if !sameRows(on, row) then throw new PathMismatch("the columnar and row paths disagree")
    on

  private def runQuery(sql: String): Either[IllegalArgumentException, List[Vector[Cell]]] =
    try Right(runPaths(sql))
    catch case refused: IllegalArgumentException => Left(refused)

  /** The failure message for a successful query, or `None` when it matches DuckDB. */
  private def verifyAgainstDuckDB(
      name: String,
      sql: String,
      got: List[Vector[Cell]],
  ): Option[String] =
    try
      val expected = DuckConformance.query(sql, tables)
      if sameRows(got, expected) then None
      else Some(s"$name: Scarlet and DuckDB differ")
    catch case duck: Exception => Some(s"$name: DuckDB rejected the query: ${duck.getMessage}")

  "everyday SQL" should "agree with DuckDB, or be refused on the pinned list" in {
    val refused = refusedNames
    val failures = new scala.collection.mutable.ArrayBuffer[String]()
    val unlisted = new scala.collection.mutable.ArrayBuffer[(String, String)]()
    queryNames.foreach { name =>
      val sql = resourceText(s"everyday-sql/$name.sql")
      runQuery(sql) match
        case Left(error) =>
          if !refused.contains(name) then unlisted += ((name, error.getMessage))
        case Right(got) =>
          verifyAgainstDuckDB(name, sql, got) match
            case Some(failure) => failures += failure
            case None =>
              if refused.contains(name) then
                println(
                  s"$name: allowlisted query now agrees with DuckDB; remove it from everyday-refused.txt",
                )
    }
    if unlisted.nonEmpty then
      fail(
        s"${unlisted.size} queries refused but not on everyday-refused.txt: ${unlisted.map { case (n, m) => s"$n: $m" }.mkString(", ")}",
      )
    if failures.nonEmpty then fail(failures.mkString("\n"))
  }

  "a wrong answer on a formerly-refused query" should "still fail" in {
    val sql = "select count(*) from nation"
    verifyAgainstDuckDB("probe", sql, List(Vector(Cell.Int64(25L)))) shouldBe None
    verifyAgainstDuckDB("probe", sql, List(Vector(Cell.Int64(24L)))) shouldBe
      Some("probe: Scarlet and DuckDB differ")
  }
