package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.core.Cell


/** Distinct set operations run as a group over both sides, and agree with DuckDB. */
class TestSetByGroup extends AnyFlatSpec with SpillCheck:

  private lazy val input = tables(6000)

  /** The driver drops the zeros at the end of a decimal, so values are compared, not scales. */
  private def plain(cell: Cell): Cell = cell match
    case Cell.Decimal(_, scale, unscaled) =>
      val value = java.math.BigDecimal.valueOf(unscaled, scale).setScale(2)
      Cell.Decimal(18, 2, value.unscaledValue.longValue)
    case other => other

  private def check(sql: String): Unit =
    val wanted = DuckConformance.query(sql, input).toVector.map(_.map(plain))
    withClue(s"$sql in memory: ")(sameBag(inMemory(sql, input).map(_.map(plain)), wanted))
    for
      budget <- Vector(Tiny, Usual)
      threads <- Vector(1, 4)
    do
      withClue(s"$sql with $budget bytes and $threads threads: ") {
        sameBag(spilled(sql, input, budget, threads)._1.map(_.map(plain)), wanted)
      }

  Vector("intersect", "except").foreach { op =>
    s"a distinct $op" should "agree with DuckDB for every kind of key, with nulls" in {
      check(s"select k from t $op select k from u")
      check(s"select v from t $op select v from u where id % 3 = 0")
      check(s"select w from t $op select w from u")
      check(s"select day, w, k from t $op select day, w, k from u")
      check(s"select d, hot from t $op select d, hot from u")
      check(s"select d from t $op select d from u")
      check(s"select x, b, k from t $op select x, b, k from u")
    }

    it should s"read grouped, distinct, joined and empty sides of $op" in {
      check(s"select distinct k, hot from t $op select distinct hot, k from u")
      check(s"select k from t group by k having count(*) > 2 $op select k from u where id < 900")
      check(s"select t.w from t join u on t.id = u.id $op select w from u where k < 400")
      check(s"select k, w from t where id < 0 $op select k, w from u")
      check(s"select k, w from t $op select k, w from u where id < 0")
      check(s"(select k from t $op select k from u) $op select hot from t")
    }
  }
