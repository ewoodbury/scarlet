package com.ewoodbury.scarlet.columnar

import java.lang.invoke.MethodHandles

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import userfunctions.FusedUserFixtures1364

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.ColumnExpr
import com.ewoodbury.scarlet.javaapi.sql.SqlFunction

/**
 * The fused numeric pass runs two or more calls in one loop. One call stays on the existing
 * per-function loop, so the fused-run counter stays at zero.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.IterableOps"),
)
final class TestFusedUserPass1364 extends AnyFunSuite with Matchers:

  private def user(name: String) =
    SqlFunction.resolve(
      name,
      SqlFunction.of(MethodHandles.lookup(), classOf[FusedUserFixtures1364], name),
    )

  private def f64(values: Array[Double]): Float64Column =
    Float64Column.of(values, Validity.allValid(values.length), values.length)

  private def f64(values: Array[Double], present: Array[Boolean]): Float64Column =
    Float64Column.of(values, Validity.packed(present), values.length)

  private def i32(values: Array[Int]): Int32Column =
    Int32Column.of(values, Validity.allValid(values.length), values.length)

  private def i64(values: Array[Long]): Int64Column =
    Int64Column.of(values, Validity.allValid(values.length), values.length)

  private def run(fields: Vector[ColumnField], columns: Vector[Column], steps: Vector[Step]) =
    val length = fields.length match
      case 0 => 0
      case _ => columns.lift(0).map(_.length).getOrElse(0)
    NarrowPipeline.run(fields, new ColumnBatch(columns.map(_.logicalType), columns, length), steps)

  private def cells(fields: Vector[ColumnField], columns: Vector[Column], steps: Vector[Step]) =
    val (outFields, out) = run(fields, columns, steps)
    WideBatch.decode(out, outFields).map(_.cells.drop(fields.length))

  test("one call does not fuse, and two or eleven calls are one run") {
    val o1 = user("o1")
    val fields = Vector(ColumnField("n", ColumnKind.Float64))
    val column = Vector(f64(Array(1.0, 2.0)))
    val one = Vector(Step.Compute(ColumnExpr.UserCall(o1, Vector(0), None), "a"))
    FusedUserCalls.resetGroupsForTest()
    FusedUserCalls.take(fields, one, 0) shouldBe 0
    cells(fields, column, one) shouldBe Vector(
      Vector(Cell.Float64(2.0)),
      Vector(Cell.Float64(3.0)),
    )
    FusedUserCalls.groupsForTest shouldBe 0

    val names = Array("o1", "o2", "o3", "o4", "o5", "o6", "o7", "o8", "o9", "o10", "id")
    val many = names.toVector.map { name =>
      Step.Compute(ColumnExpr.UserCall(user(name), Vector(0), None), name)
    }
    FusedUserCalls.take(fields, many, 0) shouldBe 11
    FusedUserCalls.resetGroupsForTest()
    val got = cells(fields, column, many)
    got.lift(0).map(_.lift(0)) shouldBe Some(Some(Cell.Float64(2.0)))
    got.lift(0).map(_.lift(9)) shouldBe Some(Some(Cell.Float64(11.0)))
    got.lift(0).map(_.lift(10)) shouldBe Some(Some(Cell.Float64(1.0)))
    FusedUserCalls.groupsForTest shouldBe 1
  }

  test("a cast between calls is inside the run, and a trailing cast is not") {
    val fields = Vector(
      ColumnField("n", ColumnKind.Float64),
      ColumnField("m", ColumnKind.Int32),
    )
    val columns = Vector(f64(Array(1.0, 4.0)), i32(Array(5, 6)))
    val steps = Vector(
      Step.Compute(ColumnExpr.UserCall(user("o1"), Vector(0), None), "a"),
      Step.Compute(ColumnExpr.Cast(1, ColumnKind.Float64), "md"),
      Step.Compute(ColumnExpr.UserCall(user("cheap"), Vector(0, 3), None), "c"),
      Step.Compute(ColumnExpr.Cast(1, ColumnKind.Int64), "tail"),
    )
    FusedUserCalls.take(fields, steps, 0) shouldBe 3
    FusedUserCalls.resetGroupsForTest()
    val got = cells(fields, columns, steps)
    got.lift(0) shouldBe Some(
      Vector(Cell.Float64(2.0), Cell.Float64(5.0), Cell.Float64(6.0), Cell.Int64(5L)),
    )
    FusedUserCalls.groupsForTest shouldBe 1
  }

  test("a later call reads the earlier result") {
    val fields = Vector(ColumnField("n", ColumnKind.Float64))
    val steps = Vector(
      Step.Compute(ColumnExpr.UserCall(user("o1"), Vector(0), None), "a"),
      Step.Compute(ColumnExpr.UserCall(user("o1"), Vector(1), None), "b"),
    )
    FusedUserCalls.resetGroupsForTest()
    cells(fields, Vector(f64(Array(10.0))), steps) shouldBe Vector(
      Vector(Cell.Float64(11.0), Cell.Float64(12.0)),
    )
    FusedUserCalls.groupsForTest shouldBe 1
  }

  test("null inputs and a false mask skip the call") {
    val tick = user("tick")
    val fields = Vector(ColumnField("n", ColumnKind.Float64), ColumnField("flag", ColumnKind.Bool))
    val columns = Vector(
      f64(Array(1.0, 2.0, 3.0), Array(true, false, true)),
      BoolColumn.of(Array[Byte](1, 1, 0), Validity.allValid(3), 3),
    )
    val steps = Vector(
      Step.Compute(ColumnExpr.UserCall(tick, Vector(0), None), "a"),
      Step.Compute(ColumnExpr.UserCall(tick, Vector(0), Some(1)), "b"),
    )
    FusedUserFixtures1364.reset()
    FusedUserCalls.resetGroupsForTest()
    val got = cells(fields, columns, steps)
    got shouldBe Vector(
      Vector(Cell.Float64(2.0), Cell.Float64(2.0)),
      Vector(Cell.Null, Cell.Null),
      Vector(Cell.Float64(4.0), Cell.Null),
    )
    FusedUserFixtures1364.calls.get() shouldBe 3
    FusedUserCalls.groupsForTest shouldBe 1
  }

  test("int and long calls share a run") {
    val fields = Vector(ColumnField("i", ColumnKind.Int32), ColumnField("l", ColumnKind.Int64))
    val steps = Vector(
      Step.Compute(ColumnExpr.UserCall(user("inc"), Vector(0), None), "a"),
      Step.Compute(ColumnExpr.UserCall(user("addI"), Vector(0, 0), None), "b"),
      Step.Compute(ColumnExpr.UserCall(user("incL"), Vector(1), None), "c"),
      Step.Compute(ColumnExpr.UserCall(user("addL"), Vector(1, 1), None), "d"),
    )
    FusedUserCalls.resetGroupsForTest()
    cells(fields, Vector(i32(Array(2)), i64(Array(5L))), steps) shouldBe Vector(
      Vector(Cell.Int32(3), Cell.Int32(4), Cell.Int64(6L), Cell.Int64(10L)),
    )
    FusedUserCalls.groupsForTest shouldBe 1
  }

  test("an empty batch still counts as one fused run") {
    val fields = Vector(ColumnField("n", ColumnKind.Float64))
    val steps = Vector(
      Step.Compute(ColumnExpr.UserCall(user("o1"), Vector(0), None), "a"),
      Step.Compute(ColumnExpr.UserCall(user("o2"), Vector(0), None), "b"),
    )
    FusedUserCalls.resetGroupsForTest()
    val (outFields, out) = run(fields, Vector(f64(Array.empty[Double])), steps)
    out.length shouldBe 0
    outFields.length shouldBe 3
    FusedUserCalls.groupsForTest shouldBe 1
  }

  test("a repeated name is refused before any call") {
    val fields = Vector(ColumnField("n", ColumnKind.Float64))
    val steps = Vector(
      Step.Compute(ColumnExpr.UserCall(user("o1"), Vector(0), None), "x"),
      Step.Compute(ColumnExpr.UserCall(user("o2"), Vector(0), None), "x"),
    )
    FusedUserFixtures1364.reset()
    FusedUserCalls.resetGroupsForTest()
    val failure = intercept[IllegalArgumentException] {
      run(fields, Vector(f64(Array(1.0))), steps)
    }
    failure.getMessage should include("already exists")
    FusedUserFixtures1364.calls.get() shouldBe 0
    FusedUserCalls.groupsForTest shouldBe 0
  }

  test("an exception names the function that threw") {
    val fields = Vector(ColumnField("n", ColumnKind.Float64))
    val steps = Vector(
      Step.Compute(ColumnExpr.UserCall(user("id"), Vector(0), None), "a"),
      Step.Compute(ColumnExpr.UserCall(user("boom"), Vector(0), None), "b"),
    )
    val failure = intercept[IllegalArgumentException] {
      run(fields, Vector(f64(Array(1.0, 2.0))), steps)
    }
    failure.getMessage should include("boom")
    failure.getCause shouldBe a[IllegalStateException]
  }

  test("repeated chunks each fuse once, and one call still does not") {
    val fields = Vector(ColumnField("n", ColumnKind.Float64))
    val fused = Vector(
      Step.Compute(ColumnExpr.UserCall(user("o1"), Vector(0), None), "a"),
      Step.Compute(ColumnExpr.UserCall(user("o2"), Vector(0), None), "b"),
    )
    val repeated = new NarrowPipeline.Repeated(fields, fused)
    FusedUserCalls.resetGroupsForTest()
    val sizes = Array(4096, 4096, 1)
    var at = 0
    var index = 0
    while index < sizes.length do
      val size = sizes(index)
      val values = Array.tabulate(size)(row => (at + row).toDouble)
      val batch = new ColumnBatch(
        Vector(LogicalType.Float64),
        Vector(f64(values)),
        size,
      )
      val out = repeated.run(batch)
      out.length shouldBe size
      val decoded = WideBatch.decode(
        out,
        Vector(
          ColumnField("n", ColumnKind.Float64),
          ColumnField("a", ColumnKind.Float64),
          ColumnField("b", ColumnKind.Float64),
        ),
      )
      decoded.lift(0).map(_.cells.lift(1)) shouldBe Some(Some(Cell.Float64(at.toDouble + 1.0)))
      at += size
      index += 1
    FusedUserCalls.groupsForTest shouldBe 3

    val alone = Vector(Step.Compute(ColumnExpr.UserCall(user("o1"), Vector(0), None), "a"))
    FusedUserCalls.resetGroupsForTest()
    val once = new NarrowPipeline.Repeated(fields, alone)
    val single = once.run(
      new ColumnBatch(Vector(LogicalType.Float64), Vector(f64(Array(1.0))), 1),
    )
    single.length shouldBe 1
    FusedUserCalls.groupsForTest shouldBe 0
  }

  test("a nested chain matches the unfolded values on first and cached runs") {
    val fields = Vector(ColumnField("n", ColumnKind.Float64))
    val chain = Vector(
      Step.Compute(ColumnExpr.UserCall(user("o1"), Vector(0), None), "a"),
      Step.Compute(ColumnExpr.UserCall(user("o2"), Vector(1), None), "b"),
      Step.Compute(ColumnExpr.UserCall(user("o3"), Vector(2), None), "c"),
    )
    // o3(o2(o1(x))) is x + 1 + 2 + 3. The second run reuses the cached descriptor
    // and hidden-class pass, so both runs must give the same cells.
    val first = cells(fields, Vector(f64(Array(10.0, 20.0))), chain)
    val second = cells(fields, Vector(f64(Array(10.0, 20.0))), chain)
    first shouldBe second
    first shouldBe Vector(
      Vector(Cell.Float64(11.0), Cell.Float64(13.0), Cell.Float64(16.0)),
      Vector(Cell.Float64(21.0), Cell.Float64(23.0), Cell.Float64(26.0)),
    )
  }

  test("a chained call after a dense batch keeps nulls in a later batch") {
    val fields = Vector(ColumnField("n", ColumnKind.Float64))
    val chain = Vector(
      Step.Compute(ColumnExpr.UserCall(user("o1"), Vector(0), None), "a"),
      Step.Compute(ColumnExpr.UserCall(user("o2"), Vector(1), None), "b"),
    )
    // Dense batch first: the cached descriptor must not be reused for a
    // batch whose intermediate result carries nulls.
    cells(fields, Vector(f64(Array(10.0, 20.0))), chain) shouldBe Vector(
      Vector(Cell.Float64(11.0), Cell.Float64(13.0)),
      Vector(Cell.Float64(21.0), Cell.Float64(23.0)),
    )
    cells(
      fields,
      Vector(f64(Array(10.0, 20.0, 30.0), Array(true, false, true))),
      chain,
    ) shouldBe Vector(
      Vector(Cell.Float64(11.0), Cell.Float64(13.0)),
      Vector(Cell.Null, Cell.Null),
      Vector(Cell.Float64(31.0), Cell.Float64(33.0)),
    )
  }

  test("a chained call after a batch with nulls keeps a later dense batch dense") {
    val fields = Vector(ColumnField("n", ColumnKind.Float64))
    val chain = Vector(
      Step.Compute(ColumnExpr.UserCall(user("o1"), Vector(0), None), "a"),
      Step.Compute(ColumnExpr.UserCall(user("o2"), Vector(1), None), "b"),
    )
    // Batch with nulls first: the cached descriptor must not be reused for a
    // dense batch, whose intermediate result has no presence array.
    cells(
      fields,
      Vector(f64(Array(10.0, 20.0, 30.0), Array(true, false, true))),
      chain,
    ) shouldBe Vector(
      Vector(Cell.Float64(11.0), Cell.Float64(13.0)),
      Vector(Cell.Null, Cell.Null),
      Vector(Cell.Float64(31.0), Cell.Float64(33.0)),
    )
    cells(fields, Vector(f64(Array(10.0, 20.0))), chain) shouldBe Vector(
      Vector(Cell.Float64(11.0), Cell.Float64(13.0)),
      Vector(Cell.Float64(21.0), Cell.Float64(23.0)),
    )
  }
