package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.Sql

/** Grouped `count(column)` counts non-null values. `count(*)` still counts rows. */
class TestSqlPresent extends AnyFlatSpec with Matchers with SqlBatch with SqlCells:

  "an empty string" should "count, and a null should not" in {
    val tables = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 1, 1)),
          WideInput.nullableStrings("phrase", Array("", "a", ""), Array(true, true, false)),
        ),
        1,
      ),
    )
    run("select id, count(phrase) as present from t group by id", tables) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(2L)),
    )
  }

  "having" should "use the non-null count" in {
    val tables = Map("t" -> measured())
    run(
      "select id, count(v) as present from t group by id having count(v) > 0 order by id",
      tables,
    ) shouldBe List(Vector(Cell.Int32(1), Cell.Int64(1L)))
  }

  "no group" should "count nulls out of one global row" in {
    val tables = Map("t" -> measured())
    run("select count(v) as present, count(*) as rows from t", tables) shouldBe List(
      Vector(Cell.Int64(1L), Cell.Int64(3L)),
    )
    val empty = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(WideInput.nullableInts("v", Array.empty[Int], Array.empty[Boolean])),
        1,
      ),
    )
    run("select count(v) as present, count(*) as rows from t", empty) shouldBe List(
      Vector(Cell.Int64(0L), Cell.Int64(0L)),
    )
  }

  "a bool" should "stay refused" in {
    val tables = Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1)),
          WideInput.bools("flag", Array(true)),
        ),
        1,
      ),
    )
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run("select id, count(flag) from t group by id", tables)
    }
    failed.getMessage should include("Bool")
  }

  private def measured(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 1, 2)),
        WideInput.nullableInts("v", Array(4, 0, 0), Array(true, false, false)),
      ),
      1,
    )
