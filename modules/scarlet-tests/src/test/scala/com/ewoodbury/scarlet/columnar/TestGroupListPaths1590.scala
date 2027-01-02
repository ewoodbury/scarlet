package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.core.{BinaryBytes, ColumnField, ColumnKind}

/** Assignment 1590 part 1: which grouping path each aggregate and input kind takes. */
@SuppressWarnings(Array("org.wartremover.warts.All"))
final class TestGroupListPaths1590 extends AnyFlatSpec with Matchers:

  private def inputOf(kind: ColumnKind): WideInput =
    val present = Array(true, true, false)
    kind match
      case ColumnKind.Int32 => WideInput.nullableInts("v", Array(1, 2, 0), present)
      case ColumnKind.Int64 =>
        WideInput.nullableLongs("v", Array(1L, 2L, 0L), present)
      case ColumnKind.Float64 =>
        WideInput.nullableDoubles("v", Array(1.5, 2.5, 0.0), present)
      case ColumnKind.Float32 =>
        WideInput.nullableFloats("v", Array(1.5f, 2.5f, 0.0f), present)
      case ColumnKind.Bool =>
        WideInput.nullableBools("v", Array(true, false, false), present)
      case ColumnKind.Utf8 =>
        WideInput.nullableStrings("v", Array("a", "b", ""), present)
      case ColumnKind.Decimal(precision, scale) =>
        WideInput.nullableDecimals("v", precision, scale, Array(100L, 200L, 0L), present)
      case ColumnKind.Date => WideInput.nullableDates("v", Array(1, 2, 0), present)
      case ColumnKind.Timestamp => WideInput.nullableTimestamps("v", Array(1L, 2L, 0L), present)
      case ColumnKind.Time => WideInput.nullableTimes("v", Array(1L, 2L, 0L), present)
      case ColumnKind.Binary =>
        WideInput.nullableBinaries(
          "v",
          Array(BinaryBytes(Array[Byte](1)), BinaryBytes(Array[Byte](2)), BinaryBytes.empty),
          present,
        )
      case ColumnKind.Uuid =>
        WideInput.nullableUuids("v", Array(1L, 2L, 0L), Array(3L, 4L, 0L), present)
      case other => fail(s"unexpected kind $other")

  private val kinds: Vector[(String, ColumnKind)] = Vector(
    "Int32" -> ColumnKind.Int32,
    "Int64" -> ColumnKind.Int64,
    "Float32" -> ColumnKind.Float32,
    "Float64" -> ColumnKind.Float64,
    "Decimal" -> ColumnKind.Decimal(9, 2),
    "Bool" -> ColumnKind.Bool,
    "Utf8" -> ColumnKind.Utf8,
    "Date" -> ColumnKind.Date,
    "Timestamp" -> ColumnKind.Timestamp,
    "Time" -> ColumnKind.Time,
    "Binary" -> ColumnKind.Binary,
    "Uuid" -> ColumnKind.Uuid,
  )

  private val measures: Vector[(String, Measure)] = Vector(
    "sum" -> Measure.Sum(1),
    "min" -> Measure.Min(1),
    "max" -> Measure.Max(1),
    "present" -> Measure.Present(1),
    "distinct" -> Measure.Distinct(1),
    "stddev_samp" -> Measure.StdDev(1, sample = true),
    "stddev_pop" -> Measure.StdDev(1, sample = false),
    "var_samp" -> Measure.Variance(1, sample = true),
    "var_pop" -> Measure.Variance(1, sample = false),
  )

  "the group-list path audit" should "report every aggregate over every input kind" in {
    val keys = Vector(0)
    val rows = Vector.newBuilder[String]
    kinds.foreach { (kindName, kind) =>
      val keyInput = WideInput.ints("k", Array(1, 1, 2))
      val batch = WideBatch.encode(WideColumns(Vector(keyInput, inputOf(kind))))
      val fields = Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", kind))
      measures.foreach { (measureName, measure) =>
        val path =
          try WideGroupList.pathOf(Seq(batch), fields, keys, Vector(measure))
          catch case error: Exception => s"refused:${error.getClass.getSimpleName}"
        rows += s"$kindName\t$measureName\t$path"
      }
    }
    val report = rows.result()
    report.foreach(line => info(line))
    report.size shouldBe kinds.size * measures.size
    report.map(_.split('\t')(2)).foreach { path =>
      path should (be("ungrouped") or be("grouped") or be("averaged") or be("spread") or
        be("counted") or be("decimalKeyed") or be("multiKey") or be("fold") or
        startWith("refused:"))
    }
  }
