package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.core.Cell
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Joins with a comparison of both sides agree with DuckDB, above all when only counted. */
class TestCompareJoins extends AnyFlatSpec with SpillCheck:

  private lazy val input = Map("t" -> rowsOf(25, 0), "u" -> rowsOf(1000, 100))

  private def check(sql: String): Unit =
    val _ = inMemory("select id from t", input)
    sameAs(sql)
    // The rows are counted batch by batch when files may be written.
    EngineConfig.set(spilling(Tiny))
    sameAs(sql)
    EngineConfig.set(spilling(Usual))
    sameAs(sql)

  private def sameAs(sql: String): Unit =
    withClue(s"$sql: ") {
      val got = Sql.run(sql, input) match
        case QueryResult.Rows(rows) => rows.collect().toVector.map(_.cells)
        case QueryResult.Value(found, _) => Vector(Vector(found.fold(Cell.Null)(Cell.Int64(_))))
      sameBag(got, DuckConformance.query(sql, input).toVector)
    }

  Vector(
    "select count(*) c from t a join u s on s.hot > a.id",
    "select count(*) c from t a join u s on a.id < s.hot",
    "select count(*) c from t a, u s where s.hot > a.id",
    "select a.id, s.id from t a join u s on s.hot > a.id",
    "select count(*) c, sum(s.id) q from t a join u s on s.hot > a.id",
    "select count(*) c, sum(a.id) q from t a join u s on s.hot > a.id",
    "select s.k, count(*) c from t a join u s on s.hot > a.id group by s.k",
    "select count(*) c from u s join t a on s.hot > a.id",
    "select count(*) c from u s join t a on s.hot > a.id and a.id > 3",
    "select count(*) c from t a join u s on s.v > a.v",
    "select count(*) c from t a join u s on s.hot + 1 > a.id",
    "select count(*) c from t a join u s on s.hot > a.id where s.id > 300",
    "select count(*) c from t a join u s on s.id = a.id + 100 and s.hot > a.id",
    "select count(*) c from t a join u s on s.id = a.id + 100 where s.hot > a.id",
    "select count(*) c from t a join u s on s.id = a.id + 100",
    "select count(*) c from t a join u s on s.hot = a.hot and s.k = a.k",
    "select count(*) c from t a join u s on s.hot = a.hot and s.id = a.id + 100 and s.k <> a.k",
    "select sum(s.v) c from t a join u s on s.hot = a.hot and s.k > a.k",
    "select count(*) c from t a join u s on s.hot = a.hot and s.w > a.w and s.d < a.d",
    "select count(*) c from t a join u s on s.hot = a.hot join u o on o.id = s.id and o.x > a.x",
    "select count(*) c from t a left join u s on s.id = a.id + 100 where s.hot > a.id",
    "select count(*) c from (select id i, hot h from t) a join u s on s.hot = a.h and s.id > a.i",
  ).foreach { sql =>
    "a join" should s"agree: $sql" in check(sql)
  }
