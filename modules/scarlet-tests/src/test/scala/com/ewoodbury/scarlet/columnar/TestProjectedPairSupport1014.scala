package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.columnar.internal.ProjectedPairSupport
import com.ewoodbury.scarlet.columnar.internal.Selection
import com.ewoodbury.scarlet.columnar.internal.StringPairProject

/** Pins the helpers consolidated into `ProjectedPairSupport` (1014): string/long slot
  * dispatch, their refusal messages, and the open-addressed `locate` probe.
  */
@SuppressWarnings(Array("org.wartremover.warts.Null"))
final class TestProjectedPairSupport1014 extends AnyFlatSpec with ColumnKernelFixture:

  "stringSlot" should "map key and value steps to their slots" in {
    ProjectedPairSupport.stringSlot(Selection.Step.Utf8(0, _ => true)) match
      case StringPairProject.Slot.Key(keep) => keep("x") shouldBe true
      case other => fail(s"expected Key slot, got $other")
    ProjectedPairSupport.stringSlot(Selection.Step.Int32(1, _ => true)) match
      case StringPairProject.Slot.Value(keep) => keep(3) shouldBe true
      case other => fail(s"expected Value slot, got $other")
  }

  it should "refuse other columns and kinds by name" in {
    val wrongColumn = the[IllegalStateException] thrownBy
      ProjectedPairSupport.stringSlot(Selection.Step.Utf8(2, _ => true))
    wrongColumn.getMessage should include("pair slot must be a key or a value, got 2")
    val wrongKind = the[IllegalStateException] thrownBy
      ProjectedPairSupport.stringSlot(Selection.Step.Float64(0, _ => true))
    wrongKind.getMessage should include("slot above a string pair project")
  }

  "longSlot" should "map key and value steps to their columns" in {
    val key = ProjectedPairSupport.longSlot(Selection.Step.Int64(0, _ => true))
    key._1 shouldBe 0
    key._2(3L) shouldBe true
    val value = ProjectedPairSupport.longSlot(Selection.Step.Int64(1, _ => true))
    value._1 shouldBe 1
    value._2(3L) shouldBe true
  }

  it should "refuse other columns and kinds by name" in {
    val wrongColumn = the[IllegalStateException] thrownBy
      ProjectedPairSupport.longSlot(Selection.Step.Int64(2, _ => true))
    wrongColumn.getMessage should include("pair slot must be a key or a value, got 2")
    val wrongKind = the[IllegalStateException] thrownBy
      ProjectedPairSupport.longSlot(Selection.Step.Utf8(0, _ => true))
    wrongKind.getMessage should include("slot above a long pair project")
  }

  "locate" should "probe past occupied slots and find empty slots" in {
    val keys = Array[String](null, null, null, null)
    val first = ProjectedPairSupport.locate(keys, 3, "a")
    keys(first) shouldBe null
    keys(first) = "a"
    ProjectedPairSupport.locate(keys, 3, "a") shouldBe first
    val second = ProjectedPairSupport.locate(keys, 3, "b")
    keys(second) shouldBe null
    keys(second) = "b"
    ProjectedPairSupport.locate(keys, 3, "b") shouldBe second
  }

end TestProjectedPairSupport1014
