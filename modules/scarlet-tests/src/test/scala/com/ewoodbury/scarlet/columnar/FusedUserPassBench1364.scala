package com.ewoodbury.scarlet.columnar

import java.lang.invoke.MethodHandles
import java.lang.management.ManagementFactory

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, UserFunction}
import com.ewoodbury.scarlet.javaapi.sql.SqlFunction

/**
 * Local timing of one narrow loop against one loop per function. Not a cluster benchmark.
 *
 * Run with
 * `sbt "scarlet-tests/Test/runMain com.ewoodbury.scarlet.columnar.FusedUserPassBench1364"`.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Any",
    "org.wartremover.warts.Equals",
    "org.wartremover.warts.AsInstanceOf",
  ),
)
object FusedUserPassBench1364:

  private val Rows = 200_000
  private val Warmup = 2
  private val Rounds = 5

  def main(args: Array[String]): Unit =
    val names = Array("o1", "o2", "o3", "o4", "o5", "o6", "o7", "o8", "o9", "o10", "cheap")
    val functions = names.map(user)
    val values = Array.tabulate(Rows)(_.toDouble)
    val present = Array.tabulate(Rows)(row => row % 8 != 0)
    val dense = batch(f64(values))
    val pair = batch(f64(values), f64(values))
    val sparse = batch(f64(values, present), f64(values, present))
    val one = steps(Array(functions(0)))
    val eleven = elevenSteps(functions)
    val builtin = builtinSteps
    println("rows " + Rows + " extra-args " + args.length)
    report("fused-1", () => NarrowPipeline.run(oneFields, dense, one))
    report("sequential-1", () => sequential(oneFields, dense, one))
    report("fused-11", () => NarrowPipeline.run(twoFields, pair, eleven))
    report("sequential-11", () => sequential(twoFields, pair, eleven))
    report("builtin-11", () => NarrowPipeline.run(twoFields, pair, builtin))
    report("fused-11-nulls", () => NarrowPipeline.run(twoFields, sparse, eleven))
    report("sequential-11-nulls", () => sequential(twoFields, sparse, eleven))
    val text = Vector(Step.Compute(ColumnExpr.UserCall(user("blank"), Vector(0), None), "t"))
    val words = Vector(ColumnField("s", ColumnKind.Utf8))
    val textBatch = textBatchOf()
    report("text-1", () => NarrowPipeline.run(words, textBatch, text))

  private def user(name: String): UserFunction =
    SqlFunction.resolve(
      name,
      SqlFunction.of(MethodHandles.lookup(), classOf[userfunctions.FusedUserFixtures1364], name),
    )

  private val oneFields = Vector(ColumnField("n", ColumnKind.Float64))
  private val twoFields = Vector(
    ColumnField("n", ColumnKind.Float64),
    ColumnField("m", ColumnKind.Float64),
  )

  private def f64(values: Array[Double]): Float64Column =
    Float64Column.of(values, Validity.allValid(values.length), values.length)

  private def f64(values: Array[Double], present: Array[Boolean]): Float64Column =
    Float64Column.of(values, Validity.packed(present), values.length)

  private def batch(columns: Float64Column*): ColumnBatch =
    val vector = columns.toVector
    new ColumnBatch(vector.map(_.logicalType), vector, Rows)

  private def steps(functions: Array[UserFunction]): Vector[Step] =
    functions.toVector.zipWithIndex.map { (function, index) =>
      val args = if function.arguments.length == 2 then Vector(0, 1) else Vector(0)
      Step.Compute(ColumnExpr.UserCall(function, args, None), "c" + index.toString)
    }

  private def elevenSteps(functions: Array[UserFunction]): Vector[Step] =
    functions.toVector.zipWithIndex.map { (function, index) =>
      val args = if index == functions.length - 1 then Vector(0, 1) else Vector(0)
      Step.Compute(ColumnExpr.UserCall(function, args, None), "c" + index.toString)
    }

  private def builtinSteps: Vector[Step] =
    val names = Array("b0", "b1", "b2", "b3", "b4", "b5", "b6", "b7", "b8", "b9", "b10")
    names.toVector.map { name =>
      Step.Compute(ColumnExpr.Add(0, 1), name)
    }

  private def sequential(
      fields: Vector[ColumnField],
      rows: ColumnBatch,
      work: Vector[Step],
  ): (Vector[ColumnField], ColumnBatch) =
    work.foldLeft((fields, rows)) { case ((accFields, accRows), step) =>
      step match
        case Step.Compute(expr, name) => WideExpr.append(accRows, accFields, expr, name)
        case Step.Filter(_, _) | Step.Project(_) =>
          throw new IllegalArgumentException("bench steps are computes")
    }

  private def textBatchOf(): ColumnBatch =
    val codes = new Array[Int](Rows)
    val column = DictUtf8Column.of(Array("x"), codes, Validity.allValid(Rows), Rows)
    new ColumnBatch(Vector(column.logicalType), Vector(column), Rows)

  private def report(label: String, body: () => Any): Unit =
    var warm = 0
    while warm < Warmup do
      val _ = body()
      warm += 1
    val times = new Array[Long](Rounds)
    val bytes = new Array[Long](Rounds)
    val bean = ManagementFactory.getThreadMXBean match
      case hot: com.sun.management.ThreadMXBean => hot
      case _ => null
    if bean != null then bean.setThreadAllocatedMemoryEnabled(true)
    var round = 0
    while round < Rounds do
      val before = if bean == null then 0L else bean.getCurrentThreadAllocatedBytes
      val started = System.nanoTime()
      val _ = body()
      times(round) = System.nanoTime() - started
      val after = if bean == null then 0L else bean.getCurrentThreadAllocatedBytes
      bytes(round) = after - before
      round += 1
    java.util.Arrays.sort(times)
    java.util.Arrays.sort(bytes)
    val medianMs = times(times.length / 2) / 1.0e6
    val medianBytes = bytes(bytes.length / 2)
    println(label + " median-ms " + medianMs + " allocated-bytes " + medianBytes)
