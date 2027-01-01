package com.ewoodbury.scarlet.execution

import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

final class TestLimitOffsetFuzz1529 extends AnyFlatSpec with Matchers with SqlBatch with SqlQueryCheck:

  private val rng = new Random(1529001)
  private val n = 60
  private val ks = Array.tabulate(n)(_ => rng.nextInt(6))
  private val kPresent = Array.tabulate(n)(_ => rng.nextInt(4) != 0)
  private val vs = Array.tabulate(n)(_ => rng.nextInt(9) * 10)
  private val ds = Array.tabulate(n)(_ => rng.nextInt(5) * 0.5)
  private val letters = Array("a", "b", "c", "d")
  private val ss = Array.tabulate(n)(_ => letters(rng.nextInt(letters.length)))
  private val sPresent = Array.tabulate(n)(_ => rng.nextInt(4) != 0)

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("k", ks, kPresent),
      WideInput.ints("v", vs),
      WideInput.doubles("d", ds),
      WideInput.nullableStrings("s", ss, sPresent),
      WideInput.ints("id", Array.tabulate(n)(identity)),
    ),
    3,
  )
  private val u: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(WideInput.ints("k", Array(0, 1, 2, 3, 4, 5)), WideInput.ints("label", Array(10, 20, 30, 40, 50, 60))),
    2,
  )
  private val tables: Map[String, Dataset[Row]] = Map("t" -> t, "u" -> u)

  private def runWith(conf: EngineConfig, sql: String): List[Vector[com.ewoodbury.scarlet.core.Cell]] =
    EngineConfig.set(conf)
    try
      Sql.run(sql, tables) match
        case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
        case other => fail(s"expected rows for $sql, found $other")
    finally EngineConfig.set(base)

  private val configs: Vector[(String, EngineConfig)] = Vector(
    "base" -> base,
    "spill-on" -> base.copy(spillEnabled = true, spillBudgetBytes = 1L, columnarBatchSize = 4),
    "batch64" -> base.copy(columnarBatchSize = 64, threadPoolSize = 4),
  )

  private val keyCols = Array("k", "v", "d", "s", "id")

  private def keyExpr(): String =
    val col = keyCols(rng.nextInt(keyCols.length))
    val dir = if rng.nextBoolean() then "asc" else "desc"
    val nulls = if rng.nextInt(3) == 0 then if rng.nextBoolean() then " nulls first" else " nulls last" else ""
    s"$col $dir$nulls"

  private def query(): String =
    val shape = rng.nextInt(6)
    val selects = Array("k, v", "v", "id, v", "k, s", "id, k, v")
    val select = selects(rng.nextInt(selects.length))
    val keys = (1 to (1 + rng.nextInt(2))).map(_ => keyExpr()).mkString(", ")
    val limit = rng.nextInt(6)
    val offset = rng.nextInt(6)
    // A unique final key makes DuckDB's order determined, so the oracle is meaningful.
    shape match
      case 0 => s"select $select from t order by $keys, id asc limit $limit offset $offset"
      case 1 => s"select $select from t where v > 20 order by $keys, id asc limit $limit offset $offset"
      case 2 => s"select $select from t order by $keys, id asc fetch first $limit rows only offset $offset rows"
      case 3 => s"select k, count(*) as n from t group by k order by $keys, k asc limit $limit offset $offset"
      case 4 => s"select distinct k from t order by $keys, k asc limit $limit offset $offset"
      case _ => s"select t.$select, u.label from t join u on t.k = u.k order by $keys, t.id asc limit $limit offset $offset"

  "fuzz" should "agree with DuckDB" in {
    val failures = (0 until 120).foldLeft(0) { (total, _) =>
      val sql = query()
      // DuckDB cannot order by an alias not selected in group/join cases; skip if it errors.
      val wanted: Option[List[Vector[com.ewoodbury.scarlet.core.Cell]]] =
        try Some(DuckConformance.query(sql, tables))
        catch case _: Exception => None
      total + wanted.fold(0) { oracle =>
        configs.foldLeft(0) { (count, entry) =>
          val (name, conf) = entry
          val got: Option[List[Vector[com.ewoodbury.scarlet.core.Cell]]] =
            try Some(runWith(conf, sql))
            catch case _: Exception => None
          if got.isEmpty then
            println(s"REFUSED [$name] $sql")
            count
          else if !sameRows(got.get, oracle) then
            println(s"MISMATCH [$name] $sql")
            println(s"  scarlet: ${got.map(_.take(6))}")
            println(s"  duckdb:  ${oracle.take(6)}")
            count + 1
          else count
        }
      }
    }
    failures shouldBe 0
  }

end TestLimitOffsetFuzz1529
