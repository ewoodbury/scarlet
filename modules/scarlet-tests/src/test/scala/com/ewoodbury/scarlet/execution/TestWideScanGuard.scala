package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{
  ColumnField,
  ColumnKind,
  Partition,
  Plan,
  Rel,
  Schema,
  WideColumns,
  WideInput,
  WideRow,
}

/**
 * A wide [[Rel.Scan]] reads a wide source and nothing else.
 *
 * The check is the classified kind, not the source class: a `Plan.Source[WideRow]` test erases, so
 * a typed source passes it. Before the kind check, `Rel.Scan(Schema.empty)` over an int source
 * lowered to a [[PhysicalOp.Kind.Ints]] scan and the stage decoded element data as row columns.
 */
class TestWideScanGuard extends AnyFlatSpec with Matchers:

  private val table: WideColumns =
    WideColumns(Vector(WideInput.nullableBools("b", Array(true, false), Array(true, false))))

  private val columns: Plan[WideRow] =
    Plan.Source[WideRow](Seq(Partition(table)), Plan.SourceDescriptor.Columns)

  private def lowered(schema: Schema, source: Plan[?]): Option[PhysicalOp] =
    val (op, rest) = RelStage.physical(Rel.Scan(schema), Vector(source))
    rest shouldBe empty
    op

  "a wide scan" should "lower a wide source to a columns scan" in {
    lowered(Schema.empty, columns).map(_.kind) shouldBe Some(PhysicalOp.Kind.Columns)
  }

  it should "not lower any element source" in {
    val element: Seq[(String, Plan[?])] = Seq(
      "ints" -> Plan.Source(Seq(Partition(Seq(1, 2, 3))), Plan.SourceDescriptor.Ints),
      "longs" -> Plan.Source(Seq(Partition(Seq(1L, 2L))), Plan.SourceDescriptor.Longs),
      "doubles" -> Plan.Source(Seq(Partition(Seq(1.5, 2.5))), Plan.SourceDescriptor.Doubles),
      "strings" -> Plan.Source(Seq(Partition(Seq("a", "b"))), Plan.SourceDescriptor.Strings),
      "bools" -> Plan.Source(Seq(Partition(Seq(true, false))), Plan.SourceDescriptor.Bools),
      "pairs" -> Plan.Source(
        Seq(Partition(Seq((1, 2)))),
        Plan.SourceDescriptor.Pairs,
      ),
      "long pairs" -> Plan.Source(
        Seq(Partition(Seq((1L, 2L)))),
        Plan.SourceDescriptor.LongPairs,
      ),
      "floats" -> Plan.Source(
        Seq(Partition(Seq(1.0f, 2.0f))),
        Plan.SourceDescriptor.Float32s,
      ),
    )
    element.foreach { case (label, source) =>
      withClue(label) {
        lowered(Schema.empty, source).isEmpty shouldBe true
      }
    }
  }

  it should "not lower a source whose kind is inferred" in {
    // An unknown descriptor is classified from the data; inference must not smuggle in a scan.
    lowered(Schema.empty, Plan.Source(Seq(Partition(Seq(1, 2, 3))))).isEmpty shouldBe true
  }

  it should "decline an element source when a schema is stated" in {
    // A stated schema is compared only against a source whose fields are known, so an int source
    // is not a disagreement: the scan is simply not a wide one.
    val stated = Schema(Vector(ColumnField("b", ColumnKind.Bool)))
    val ints = Plan.Source(Seq(Partition(Seq(1, 2, 3))), Plan.SourceDescriptor.Ints)
    lowered(stated, ints).isEmpty shouldBe true
  }
