package com.ewoodbury.scarlet.columnar

import java.lang.invoke.MethodHandles

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import userfunctions.LambdaPredicateFixtures1629

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.ColumnExpr
import com.ewoodbury.scarlet.javaapi.sql.SqlFunction

/** Assignment 1629: a boolean user predicate closes a fused numeric run. */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.IterableOps"),
)
final class TestLambdaPredicate1629 extends AnyFunSuite with Matchers:

  private def user(name: String) =
    SqlFunction.resolve(
      name,
      SqlFunction.of(MethodHandles.lookup(), classOf[LambdaPredicateFixtures1629], name),
    )

  private def f64(values: Array[Double]): Float64Column =
    Float64Column.of(values, Validity.allValid(values.length), values.length)

  private def f64(values: Array[Double], present: Array[Boolean]): Float64Column =
    Float64Column.of(values, Validity.packed(present), values.length)

  private def run(fields: Vector[ColumnField], columns: Vector[Column], steps: Vector[Step]) =
    val length = columns.headOption.map(_.length).getOrElse(0)
    NarrowPipeline.run(fields, new ColumnBatch(columns.map(_.logicalType), columns, length), steps)

  private def lastCells(
      fields: Vector[ColumnField],
      columns: Vector[Column],
      steps: Vector[Step],
  ) =
    val (outFields, out) = run(fields, columns, steps)
    WideBatch.decode(out, outFields).map(_.cells.lastOption)

  private def chain(): Vector[Step] =
    Vector(
      Step.Compute(ColumnExpr.UserCall(user("f1"), Vector(0), None), "e1"),
      Step.Compute(ColumnExpr.UserCall(user("f2"), Vector(1), None), "e2"),
      Step.Compute(ColumnExpr.UserCall(user("f3"), Vector(2), None), "e3"),
    )

  test("numeric chain plus boolean predicate is one fused run") {
    val fields = Vector(ColumnField("x", ColumnKind.Float64))
    val steps = chain() ++ Vector(
      Step.Compute(ColumnExpr.UserCall(user("positive"), Vector(3), None), "p"),
    )
    FusedUserCalls.take(fields, steps, 0) shouldBe 4
    FusedUserCalls.resetGroupsForTest()
    lastCells(fields, Vector(f64(Array(0.0, 9.0, 10.0, 11.0, 20.0))), steps) shouldBe Vector(
      Some(Cell.Bool(false)),
      Some(Cell.Bool(false)),
      Some(Cell.Bool(false)),
      Some(Cell.Bool(true)),
      Some(Cell.Bool(true)),
    )
    FusedUserCalls.groupsForTest shouldBe 1
  }

  test("predicate on null input is null, not called") {
    val fields = Vector(ColumnField("x", ColumnKind.Float64))
    val steps = chain() ++ Vector(
      Step.Compute(ColumnExpr.UserCall(user("positive"), Vector(3), None), "p"),
    )
    FusedUserCalls.resetGroupsForTest()
    lastCells(
      fields,
      Vector(f64(Array(9.0, 0.0, 11.0), Array(true, false, true))),
      steps,
    ) shouldBe Vector(
      Some(Cell.Bool(false)),
      Some(Cell.Null),
      Some(Cell.Bool(true)),
    )
    FusedUserCalls.groupsForTest shouldBe 1
  }

  test("throwing predicate names the function") {
    val fields = Vector(ColumnField("x", ColumnKind.Float64))
    val steps = chain() ++ Vector(
      Step.Compute(ColumnExpr.UserCall(user("boom"), Vector(3), None), "p"),
    )
    val thrown = intercept[ScarletUserFailure] {
      run(fields, Vector(f64(Array(1.0))), steps)
    }
    thrown.getMessage should include("predicate boom")
  }

  test("empty input runs the fused pass over zero rows") {
    val fields = Vector(ColumnField("x", ColumnKind.Float64))
    val steps = chain() ++ Vector(
      Step.Compute(ColumnExpr.UserCall(user("positive"), Vector(3), None), "p"),
    )
    FusedUserCalls.resetGroupsForTest()
    lastCells(fields, Vector(f64(Array.empty)), steps) shouldBe Vector.empty[Option[Cell]]
    FusedUserCalls.groupsForTest shouldBe 1
  }

  test("one numeric call plus a predicate fuses") {
    val fields = Vector(ColumnField("x", ColumnKind.Float64))
    val steps = Vector(
      Step.Compute(ColumnExpr.UserCall(user("fall"), Vector(0), None), "e1"),
      Step.Compute(ColumnExpr.UserCall(user("positive"), Vector(1), None), "p"),
    )
    FusedUserCalls.take(fields, steps, 0) shouldBe 2
    FusedUserCalls.resetGroupsForTest()
    lastCells(fields, Vector(f64(Array(9.0, 11.0, 20.0))), steps) shouldBe Vector(
      Some(Cell.Bool(false)),
      Some(Cell.Bool(true)),
      Some(Cell.Bool(true)),
    )
    FusedUserCalls.groupsForTest shouldBe 1
  }

  test("one predicate alone does not fuse") {
    val fields = Vector(ColumnField("x", ColumnKind.Float64))
    val steps = Vector(Step.Compute(ColumnExpr.UserCall(user("positive"), Vector(0), None), "p"))
    FusedUserCalls.take(fields, steps, 0) shouldBe 0
    lastCells(fields, Vector(f64(Array(9.0, 11.0))), steps) shouldBe Vector(
      Some(Cell.Bool(false)),
      Some(Cell.Bool(true)),
    )
  }
