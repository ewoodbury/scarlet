package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/** sqlRel rebuilds the plan from Rel and returns the same rows. */
class TestSqlBind extends AnyFlatSpec with Matchers:

  "a filtered select" should "match with sqlRel on" in {
    ExecutionModuleSupport.initialize()
    val saved = ScarletConf.get
    val table = DistCollection.ofColumns(Vector(WideInput.ints("n", Array(1, 0, 2))), 1)
    val tables = Map("t" -> table)
    try
      ScarletConf.set(saved.copy(sqlRel = false))
      val off = Sql.run("select n from t where n > 0", tables) match
        case SqlResult.Rows(rows) => rows.collect()
        case SqlResult.Value(_, _) => fail("expected rows")
      ScarletConf.set(saved.copy(sqlRel = true))
      val on = Sql.run("select n from t where n > 0", tables) match
        case SqlResult.Rows(rows) => rows.collect()
        case SqlResult.Value(_, _) => fail("expected rows")
      on shouldBe off
    finally ScarletConf.set(saved)
  }
