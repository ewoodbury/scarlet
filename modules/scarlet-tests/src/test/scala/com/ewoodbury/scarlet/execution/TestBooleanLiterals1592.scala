package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1592, part 4: Boolean and NULL literals in WHERE, HAVING and ON, alone and combined
 * with AND, OR and NOT.
 */
final class TestBooleanLiterals1592 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4)),
      WideInput.ints("k", Array(1, 1, 2, 2)),
      WideInput.ints("v", Array(10, 30, 20, 40)),
      WideInput.strings("s", Array("a", "b", "c", "d")),
    ),
    2,
  )

  private val u: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(2, 3, 5)),
      WideInput.ints("k", Array(1, 2, 2)),
      WideInput.ints("v", Array(200, 300, 500)),
    ),
    1,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.empty[Int]),
      WideInput.ints("k", Array.empty[Int]),
      WideInput.ints("v", Array.empty[Int]),
    ),
    1,
  )

  private val tables: Map[String, Dataset[Row]] =
    Map("t" -> t, "u" -> u, "ue" -> empty)

  private def agree(sql: String): Unit =
    val _ = withClue(sql)(duckPaths(sql, tables))

  "WHERE a literal" should "agree with DuckDB alone and in AND and OR" in {
    Vector(
      "select id from t where true order by id",
      "select id from t where false order by id",
      "select id from t where null order by id",
      "select id from t where true and v > 20 order by id",
      "select id from t where false and v > 20 order by id",
      "select id from t where null and v > 20 order by id",
      "select id from t where true or v > 100 order by id",
      "select id from t where false or v > 20 order by id",
      "select id from t where null or v > 20 order by id",
      "select id from t where not true order by id",
      "select id from t where not false order by id",
      "select id from t where not null order by id",
      "select id from t where (true) order by id",
      "select id from t where (false) order by id",
      "select id from t where (null) order by id",
      "select id from t where 1 = 1 and v > 20 order by id",
      "select id from t where 1 = 0 and v > 20 order by id",
      "select id from t where (true and false) or v > 20 order by id",
      "select id from t where true and (false or v > 20) order by id",
      "select id from t where not (true or v > 100) order by id",
    ).foreach(agree)
  }

  "HAVING a literal" should "agree with DuckDB alone and in AND and OR" in {
    Vector(
      "select k, count(*) as c from t group by k having true order by k",
      "select k, count(*) as c from t group by k having false order by k",
      "select k, count(*) as c from t group by k having null order by k",
      "select k, count(*) as c from t group by k having true and count(*) > 1 order by k",
      "select k, count(*) as c from t group by k having false and count(*) > 1 order by k",
      "select k, count(*) as c from t group by k having null and count(*) > 1 order by k",
      "select k, count(*) as c from t group by k having true or count(*) > 100 order by k",
      "select k, count(*) as c from t group by k having false or count(*) > 1 order by k",
      "select k, count(*) as c from t group by k having null or count(*) > 1 order by k",
      "select k, count(*) as c from t group by k having not true order by k",
      "select k, count(*) as c from t group by k having not false order by k",
      "select k, count(*) as c from t group by k having not null order by k",
      "select k, count(*) as c from t group by k having 1 = 1 order by k",
      "select k, count(*) as c from t group by k having 1 = 0 order by k",
      "select count(*) as c from t having true",
      "select count(*) as c from t having false",
      "select count(*) as c from t having null",
    ).foreach(agree)
  }

  "ON a literal" should "agree with DuckDB for inner and outer joins" in {
    Vector(
      "select t.id, u.id as uid from t join u on true order by t.id, uid",
      "select t.id, u.id as uid from t join u on false order by t.id, uid",
      "select t.id, u.id as uid from t join u on null order by t.id, uid",
      "select t.id, u.id as uid from t join u on true and t.k = u.k order by t.id, uid",
      "select t.id, u.id as uid from t join u on false and t.k = u.k order by t.id, uid",
      "select t.id, u.id as uid from t join u on null and t.k = u.k order by t.id, uid",
      "select t.id, u.id as uid from t join u on true or t.k = u.k order by t.id, uid",
      "select t.id, u.id as uid from t join u on false or t.k = u.k order by t.id, uid",
      "select t.id, u.id as uid from t join u on null or t.k = u.k order by t.id, uid",
      "select t.id, u.id as uid from t join u on 1 = 1 order by t.id, uid",
      "select t.id, u.id as uid from t join u on 1 = 0 order by t.id, uid",
      "select t.id, u.id as uid from t left join u on true or t.k = u.k order by t.id, uid",
      "select t.id, u.id as uid from t left join u on false or t.k = u.k order by t.id, uid",
      "select t.id, u.id as uid from t left join u on null or t.k = u.k order by t.id, uid",
      "select t.id, u.id as uid from t left join u on true order by t.id, uid",
      "select t.id, u.id as uid from t left join u on false order by t.id",
      "select t.id, u.id as uid from t left join u on null order by t.id",
      "select t.id, u.id as uid from t left join u on true and t.k = u.k order by t.id, uid",
      "select t.id, u.id as uid from t left join u on false and t.k = u.k order by t.id",
      "select t.id, u.id as uid from t right join u on true order by t.id nulls last, uid",
      "select u.id as uid, t.id from t right join u on false order by uid",
      "select u.id as uid, t.id from t right join u on null order by uid",
      "select t.id, u.id as uid from t full join u on true order by t.id nulls last, uid",
      "select t.id, u.id as uid from t full join u on false order by t.id nulls last, uid",
      "select t.id, u.id as uid from t full join u on null order by t.id nulls last, uid",
      "select t.id, ue.id as uid from t left join ue on true order by t.id",
      "select t.id, ue.id as uid from t left join ue on false order by t.id",
      "select t.id, ue.id as uid from t left join ue on null order by t.id",
      "select t.id, ue.id as uid from t right join ue on false order by t.id",
      "select t.id, ue.id as uid from t full join ue on false order by t.id",
    ).foreach(agree)
  }

  "a literal in a join or filter" should "work with a non-empty result width" in {
    val result = Sql.run(
      "select t.id, u.id as uid from t left join u on false order by t.id",
      tables,
    )
    result match
      case QueryResult.Rows(rows) =>
        rows.collect().toList.map(_.cells) shouldBe
          List(1, 2, 3, 4).map(id =>
            Vector(Cell.Int32(id), Cell.Null),
          )
      case other => fail(s"expected rows, got $other")
  }
