package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/** Correlated `IN` and `NOT IN` as a boolean, where a filter cannot hold them: inside `OR`,
  * `NOT`, `CASE`, and the select list. The linked set is grouped by the link, with a row
  * count, a present count, and a match flag, and the value is built per outer row. Every
  * query runs through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and
  * the DuckDB oracle on the same tables.
  */
final class TestCorrelatedInBool1523 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  // cust rows: id null on the last row; tag is the link used by most queries.
  private val cust: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("id", Array(1, 2, 3, 4, 5, 0), Array(true, true, true, true, true, false)),
      WideInput.ints("tag", Array(10, 20, 10, 30, 20, 40)),
    ),
    2,
  )

  // web rows by tag: 10 -> {1, 3, null}, 20 -> {2}, 30 -> {} (no rows), 40 -> {4}.
  private val web: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("w_tag", Array(10, 10, 10, 20, 40)),
      WideInput.nullableInts("w_val", Array(1, 3, 0, 2, 4), Array(true, true, false, true, true)),
      WideInput.ints("w_day", Array(1, 2, 1, 1, 9)),
    ),
    2,
  )

  // keys by tag: 10 -> {1, 3}, 20 -> {2}, 40 -> {4}; the selected column is the link itself.
  private val keys: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k_tag", Array(10, 10, 20, 40)),
      WideInput.ints("k_val", Array(1, 3, 2, 4)),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] = Map("cust" -> cust, "web" -> web, "keys" -> keys)

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  private val byTag = "select w_val from web where w_tag = c.tag"
  private val byTagDay = "select w_val from web where w_tag = c.tag and w_day < 2"

  "correlated IN in an OR" should "agree with DuckDB, nulls included" in {
    agree(s"select id, tag from cust c where id in ($byTag) or tag = 2 order by id nulls last, tag")
    agree(s"select id, tag from cust c where id not in ($byTag) or tag = 2 order by id nulls last, tag")
    agree(s"select id, tag from cust c where not (id in ($byTag) or tag = 2) order by id nulls last, tag")
    agree(s"select id, tag from cust c where not (id not in ($byTag) or tag = 2) order by id nulls last, tag")
    agree(s"select id, tag from cust c where not (id in ($byTag) and tag < 20) order by id nulls last, tag")
    agree(s"select id, tag from cust c where id in ($byTagDay) or tag = 2 order by id nulls last, tag")
    agree(s"select id, tag from cust c where id not in ($byTagDay) or tag = 2 order by id nulls last, tag")
  }

  "correlated IN in the select list" should "agree with DuckDB" in {
    agree(s"select id, tag, id in ($byTag), id not in ($byTag) from cust c order by id nulls last, tag")
    agree(s"select id, tag, id in ($byTagDay), id not in ($byTagDay) from cust c order by id nulls last, tag")
  }

  "correlated IN in a CASE" should "agree with DuckDB" in {
    agree(
      s"select id, case when id in ($byTag) then 1 else 0 end, " +
        s"case when id not in ($byTag) then 1 else 0 end from cust c order by id nulls last, tag",
    )
    agree(
      s"select id, case when id in ($byTag) then 'hit' when id not in ($byTag) then 'miss' else '?' end " +
        "from cust c order by id nulls last, tag",
    )
  }

  "a linked set with a null selected value" should "stay unknown, not false" in {
    // tag 10 links {1, 3, null}: id 2 misses with a null present, so NOT IN is unknown and
    // drops from a filter; id 1 and 3 match; tag 30 links nothing, so NOT IN is true.
    agree(s"select id from cust c where id not in ($byTag) order by id nulls last")
    agree(s"select id from cust c where id in ($byTag) order by id nulls last")
    agree(s"select id, id in ($byTag), id not in ($byTag) from cust c where tag = 10 order by id")
  }

  "a null outer value" should "be unknown only when the linked set is non-empty" in {
    // The last cust row has a null id and tag 40, whose linked set is {4}: unknown.
    agree(s"select id, id in ($byTag) from cust c order by tag, id nulls last")
    // Linked on the id itself, a null id links nothing: IN is false, NOT IN is true.
    agree("select id, id in (select w_val from web where w_tag = c.id) from cust c order by id nulls last")
    agree(
      "select id from cust c where id not in (select w_val from web where w_tag = c.id) order by id nulls last",
    )
  }

  "the selected column as the link" should "agree with DuckDB" in {
    agree("select id, id in (select k_val from keys where k_tag = c.tag) from cust c order by id nulls last, tag")
    agree(
      "select id from cust c where id not in (select k_val from keys where k_tag = c.tag) order by id nulls last",
    )
    agree("select id, id in (select k_val from keys where k_val = c.id) from cust c order by id nulls last")
    agree(
      "select id from cust c where id not in (select k_val from keys where k_val = c.id) order by id nulls last",
    )
  }

  "a link on the tested column, with another selected column" should "agree with DuckDB" in {
    agree(
      "select id, id in (select w_val from web where w_tag = c.id) from cust c order by id nulls last",
    )
    agree(
      "select id, id not in (select w_val from web where w_tag = c.id) from cust c order by id nulls last",
    )
  }

  "an empty inner table" should "make IN false and NOT IN true" in {
    agree(
      "select id, id in (select w_val from web where w_tag = c.tag and w_day > 99) from cust c " +
        "order by id nulls last, tag",
    )
    agree(
      "select id from cust c where id not in (select w_val from web where w_tag = c.tag and w_day > 99) " +
        "order by id nulls last, tag",
    )
  }

  "a correlated IN in a filter" should "keep its behavior" in {
    agree(s"select id from cust c where id in ($byTag) order by id nulls last")
    agree(s"select id from cust c where id not in ($byTag) order by id nulls last")
  }

end TestCorrelatedInBool1523
