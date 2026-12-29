package com.ewoodbury.scarlet.columnar

import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * One plan over many batches gives what a new plan gives for each, whatever the batch before it
 * was, and no batch changes a result that was given out earlier.
 */
class TestRepeatedPipeline extends AnyFlatSpec with Matchers:
  import ColumnExpr.*

  private val words = Vector("ash", "birch", "cedar", "elm", "fir")

  /** A batch whose nulls, dictionary, decimal shape and length differ from seed to seed. */
  private def table(seed: Int): WideColumns =
    val random = new Random(seed)
    val rows = Vector(1, 7, 64, 1000, 4095, 4096, 5000).lift(random.nextInt(7)).getOrElse(1)
    def present(nulls: Boolean) = Array.fill(rows)(!nulls || random.nextInt(4) > 0)
    val scale = if random.nextInt(8) == 0 then 3 else 2
    val texts = random.shuffle(words).take(2 + random.nextInt(3)).toArray
    WideColumns(
      Vector(
        WideInput.nullableInts(
          "i",
          Array.fill(rows)(random.nextInt(200) - 100),
          present(random.nextInt(3) == 0),
        ),
        WideInput.nullableLongs(
          "l",
          Array.fill(rows)(random.nextInt(1000).toLong),
          present(random.nextInt(3) == 0),
        ),
        WideInput.ownedDecimals("d", 12, scale, Array.fill(rows)(random.nextInt(100000).toLong)),
        WideInput.doubles("f", Array.fill(rows)(random.nextInt(50) * 0.25)),
        WideInput.strings("s", Array.fill(rows)(texts(random.nextInt(texts.length)))),
      ),
    )

  private val one = Step.Compute(Lit(ColumnLiteral.Int32(1)), "one")
  private val plans = Vector(
    "computes" -> Vector(
      one,
      Step.Compute(Sub(5, 2), "rest"),
      Step.Compute(Mul(2, 6), "net"),
      Step.Compute(Add(0, 5), "next"),
      Step.Compute(Mul(1, 1), "square"),
      Step.Compute(Cast(0, ColumnKind.Float64), "wide"),
      Step.Compute(IsNull(1), "gone"),
    ),
    "a filter, then computes" -> Vector(
      Step.Filter(0, ColumnCompare(CompareOp.Ge, ColumnLiteral.Int32(-50))),
      one,
      Step.Compute(Add(1, 5), "more"),
      Step.Compute(Compare(CompareOp.Lt, 3, 5), "small"),
      Step.Project(Vector((4, "s"), (6, "more"), (2, "d"), (7, "small"), (0, "i"))),
    ),
    "a filter on text" -> Vector(
      Step.Filter(4, ColumnCompare(CompareOp.Eq, ColumnLiteral.Utf8("cedar"))),
      one,
      Step.Compute(Add(0, 5), "next"),
    ),
    "tests of text between computes" -> Vector(
      one,
      Step.Compute(Add(0, 5), "next"),
      Step.Compute(Lit(ColumnLiteral.Utf8("cedar")), "word"),
      Step.Compute(Compare(CompareOp.Eq, 4, 7), "same"),
      Step.Filter(8, ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true))),
      Step.Compute(Mul(6, 6), "square"),
      Step.Filter(4, ColumnCompare(CompareOp.Eq, ColumnLiteral.Utf8("cedar"))),
      Step.Compute(Sub(9, 5), "less"),
    ),
    "a filter that keeps nothing" -> Vector(
      Step.Filter(1, ColumnCompare(CompareOp.Lt, ColumnLiteral.Int64(0L))),
      one,
    ),
    "projects only" -> Vector(Step.Project(Vector((2, "d"), (0, "i")))),
  )

  plans.foreach { (name, steps) =>
    s"a repeated plan of $name" should "give what a new plan gives for every batch" in {
      val fields = table(0).fields
      // The decimal's scale is a part of the schema, so batches of one schema share it.
      val batches = Vector
        .tabulate(400)(table)
        .filter(_.fields == fields)
        .map(source => WideBatch.encode(source))
      batches.length should be > 100
      val repeated = new NarrowPipeline.Repeated(fields, steps)
      val results = batches.map { batch =>
        val (out, expected) = NarrowPipeline.run(fields, batch, steps)
        val found = repeated.run(batch)
        val rows = WideBatch.decode(expected, out)
        WideBatch.decode(found, out) shouldBe rows
        (found, out, rows)
      }
      results.foreach((found, out, rows) => WideBatch.decode(found, out) shouldBe rows)
    }
  }
