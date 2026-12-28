package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

class TestLeftOuterJoinOutput_764 extends AnyFlatSpec with Matchers:

  private val intLeftFields =
    Vector(ColumnField("key", ColumnKind.Int32), ColumnField("probe", ColumnKind.Int32))
  private val intRightFields =
    Vector(ColumnField("key", ColumnKind.Int32), ColumnField("build", ColumnKind.Int32))
  private val longLeftFields =
    Vector(ColumnField("key", ColumnKind.Int64), ColumnField("probe", ColumnKind.Int32))
  private val longRightFields =
    Vector(ColumnField("key", ColumnKind.Int64), ColumnField("build", ColumnKind.Int32))
  private val decimalLeftFields =
    Vector(ColumnField("key", ColumnKind.Decimal(10, 2)), ColumnField("probe", ColumnKind.Int32))
  private val decimalRightFields =
    Vector(ColumnField("key", ColumnKind.Decimal(10, 2)), ColumnField("build", ColumnKind.Int32))
  private val stringLeftFields =
    Vector(ColumnField("key", ColumnKind.Int32), ColumnField("probe", ColumnKind.Utf8))
  private val stringRightFields =
    Vector(ColumnField("key", ColumnKind.Int32), ColumnField("build", ColumnKind.Utf8))
  private val binaryLeftFields =
    Vector(ColumnField("key", ColumnKind.Int32), ColumnField("probe", ColumnKind.Int32))
  private val binaryRightFields =
    Vector(ColumnField("key", ColumnKind.Int32), ColumnField("build", ColumnKind.Binary))

  private def wordsFor(present: Seq[Boolean]): Validity =
    val words = Validity.allocate(present.length)
    present.zipWithIndex.foreach { case (isPresent, row) =>
      if isPresent then Validity.setBit(words, row)
    }
    Validity.fromWords(words, present.length)

  private def intBatch(rows: Seq[(Option[Int], Option[Int])]): ColumnBatch =
    val keys = rows.map(_._1.getOrElse(0)).toArray
    val values = rows.map(_._2.getOrElse(0)).toArray
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32),
      Vector(
        Int32Column.of(keys, wordsFor(rows.map(_._1.isDefined)), rows.length),
        Int32Column.of(values, wordsFor(rows.map(_._2.isDefined)), rows.length),
      ),
      rows.length,
    )

  private def longBatch(rows: Seq[(Option[Long], Option[Int])]): ColumnBatch =
    val keys = rows.map(_._1.getOrElse(0L)).toArray
    val values = rows.map(_._2.getOrElse(0)).toArray
    new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int32),
      Vector(
        Int64Column.of(keys, wordsFor(rows.map(_._1.isDefined)), rows.length),
        Int32Column.of(values, wordsFor(rows.map(_._2.isDefined)), rows.length),
      ),
      rows.length,
    )

  private def decimalBatch(rows: Seq[(Option[Long], Option[Int])]): ColumnBatch =
    val keys = rows.map(_._1.getOrElse(0L)).toArray
    val values = rows.map(_._2.getOrElse(0)).toArray
    new ColumnBatch(
      Vector(LogicalType.Decimal(10, 2), LogicalType.Int32),
      Vector(
        DecimalColumn.of(10, 2, keys, wordsFor(rows.map(_._1.isDefined)), rows.length),
        Int32Column.of(values, wordsFor(rows.map(_._2.isDefined)), rows.length),
      ),
      rows.length,
    )

  private def stringBatch(rows: Seq[(Option[Int], Option[String])]): ColumnBatch =
    val dictionary = rows.flatMap(_._2).distinct.toArray
    val codes = rows.map(_._2.map(value => dictionary.indexOf(value)).getOrElse(0)).toArray
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Utf8Dict),
      Vector(
        Int32Column.of(
          rows.map(_._1.getOrElse(0)).toArray,
          wordsFor(rows.map(_._1.isDefined)),
          rows.length,
        ),
        DictUtf8Column.of(dictionary, codes, wordsFor(rows.map(_._2.isDefined)), rows.length),
      ),
      rows.length,
    )

  private def binaryBatch(rows: Seq[(Option[Int], Option[Array[Byte]])]): ColumnBatch =
    val offsets = rows
      .scanLeft(0) { (acc, row) =>
        acc + row._2.map(_.length).getOrElse(0)
      }
      .toArray
    val bytes = rows.flatMap(_._2).toArray.flatten
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Binary),
      Vector(
        Int32Column.of(
          rows.map(_._1.getOrElse(0)).toArray,
          wordsFor(rows.map(_._1.isDefined)),
          rows.length,
        ),
        BinaryColumn.of(offsets, bytes, wordsFor(rows.map(_._2.isDefined)), rows.length),
      ),
      rows.length,
    )

  private def intRows(out: ColumnBatch): Seq[(Option[Int], Option[Int], Option[Int])] =
    val (key, probe, build) = out.columns match
      case Seq(key: Int32Column, probe: Int32Column, build: Int32Column) => (key, probe, build)
      case other => throw new IllegalStateException(s"unexpected output columns: $other")
    (0 until out.length).map { row =>
      (
        Option.when(key.validity.isValid(row))(key.values(row)),
        Option.when(probe.validity.isValid(row))(probe.values(row)),
        Option.when(build.validity.isValid(row))(build.values(row)),
      )
    }

  private def longRows(out: ColumnBatch): Seq[(Option[Long], Option[Int], Option[Int])] =
    val (key, probe, build) = out.columns match
      case Seq(key: Int64Column, probe: Int32Column, build: Int32Column) => (key, probe, build)
      case other => throw new IllegalStateException(s"unexpected output columns: $other")
    (0 until out.length).map { row =>
      (
        Option.when(key.validity.isValid(row))(key.values(row)),
        Option.when(probe.validity.isValid(row))(probe.values(row)),
        Option.when(build.validity.isValid(row))(build.values(row)),
      )
    }

  private def decimalRows(out: ColumnBatch): Seq[(Option[Long], Option[Int], Option[Int])] =
    val (key, probe, build) = out.columns match
      case Seq(key: DecimalColumn, probe: Int32Column, build: Int32Column) => (key, probe, build)
      case other => throw new IllegalStateException(s"unexpected output columns: $other")
    (0 until out.length).map { row =>
      (
        Option.when(key.validity.isValid(row))(key.values(row)),
        Option.when(probe.validity.isValid(row))(probe.values(row)),
        Option.when(build.validity.isValid(row))(build.values(row)),
      )
    }

  private def stringRows(out: ColumnBatch): Seq[(Option[Int], Option[String], Option[String])] =
    val (key, probe, build) = out.columns match
      case Seq(key: Int32Column, probe: DictUtf8Column, build: DictUtf8Column) =>
        (key, probe, build)
      case other => throw new IllegalStateException(s"unexpected output columns: $other")
    (0 until out.length).map { row =>
      (
        Option.when(key.validity.isValid(row))(key.values(row)),
        Option.when(probe.validity.isValid(row))(probe.dictionary(probe.codes(row))),
        Option.when(build.validity.isValid(row))(build.dictionary(build.codes(row))),
      )
    }

  private def binaryRows(out: ColumnBatch): Seq[(Option[Int], Option[Int], Option[Seq[Byte]])] =
    val (key, probe, build) = out.columns match
      case Seq(key: Int32Column, probe: Int32Column, build: BinaryColumn) => (key, probe, build)
      case other => throw new IllegalStateException(s"unexpected output columns: $other")
    (0 until out.length).map { row =>
      (
        Option.when(key.validity.isValid(row))(key.values(row)),
        Option.when(probe.validity.isValid(row))(probe.values(row)),
        Option.when(build.validity.isValid(row))(build.value(row).toSeq),
      )
    }

  it should "put matched rows before unmatched rows in probe order for int keys" in {
    val build = intBatch(
      Seq((Some(1), Some(10)), (Some(2), None), (Some(3), Some(30))),
    )
    val probe = intBatch(
      Seq(
        (Some(3), Some(300)),
        (Some(9), Some(900)),
        (Some(1), Some(100)),
        (None, Some(50)),
        (Some(2), Some(200)),
      ),
    )
    val (_, batches) =
      WideJoin.broadcastLeftBatches(Seq(probe), Seq(build), intLeftFields, intRightFields, 0, 0)
    val single = batches match
      case Seq(only) => only
      case other => throw new IllegalStateException(s"expected one batch, got $other")
    intRows(single) shouldBe Seq(
      (Some(3), Some(300), Some(30)),
      (Some(1), Some(100), Some(10)),
      (Some(2), Some(200), None),
      (Some(9), Some(900), None),
      (None, Some(50), None),
    )
  }

  it should "keep every row in probe order when no probe key matches" in {
    val build = intBatch(Seq((Some(1), Some(10)), (Some(2), Some(20))))
    val probe = intBatch(Seq((Some(3), Some(30)), (None, Some(40)), (Some(4), Some(40))))
    val (_, out) =
      WideJoin.broadcastLeft(Seq(probe), Seq(build), intLeftFields, intRightFields, 0, 0)
    intRows(out) shouldBe Seq(
      (Some(3), Some(30), None),
      (None, Some(40), None),
      (Some(4), Some(40), None),
    )
  }

  it should "keep every row in probe order when every probe key matches" in {
    val build = intBatch(Seq((Some(1), Some(10)), (Some(2), Some(20)), (Some(3), Some(30))))
    val probe = intBatch(Seq((Some(2), Some(200)), (Some(3), Some(300)), (Some(1), Some(100))))
    val (_, out) =
      WideJoin.broadcastLeft(Seq(probe), Seq(build), intLeftFields, intRightFields, 0, 0)
    intRows(out) shouldBe Seq(
      (Some(2), Some(200), Some(20)),
      (Some(3), Some(300), Some(30)),
      (Some(1), Some(100), Some(10)),
    )
  }

  it should "emit every duplicate build row for a matched probe, matched rows first" in {
    val build = intBatch(Seq((Some(1), Some(10)), (Some(1), Some(11)), (Some(2), Some(20))))
    val probe = intBatch(Seq((Some(1), Some(100)), (Some(9), Some(900))))
    val (_, out) =
      WideJoin.broadcastLeft(Seq(probe), Seq(build), intLeftFields, intRightFields, 0, 0)
    intRows(out).sorted shouldBe Seq(
      (Some(1), Some(100), Some(10)),
      (Some(1), Some(100), Some(11)),
      (Some(9), Some(900), None),
    ).sorted
    intRows(out).lastOption shouldBe Some((Some(9), Some(900), None))
  }

  it should "put matched rows before unmatched rows for long keys" in {
    val build = longBatch(Seq((Some(1L), Some(10)), (Some(2L), Some(20))))
    val probe = longBatch(
      Seq((Some(9L), Some(900)), (Some(2L), Some(200)), (None, Some(50)), (Some(1L), Some(100))),
    )
    val (_, out) =
      WideJoin.broadcastLeft(Seq(probe), Seq(build), longLeftFields, longRightFields, 0, 0)
    longRows(out) shouldBe Seq(
      (Some(2L), Some(200), Some(20)),
      (Some(1L), Some(100), Some(10)),
      (Some(9L), Some(900), None),
      (None, Some(50), None),
    )
  }

  it should "put matched rows before unmatched rows for decimal keys" in {
    val build = decimalBatch(Seq((Some(100L), Some(10)), (Some(200L), Some(20))))
    val probe = decimalBatch(
      Seq(
        (Some(300L), Some(300)),
        (Some(200L), Some(200)),
        (None, Some(50)),
        (Some(100L), Some(100)),
      ),
    )
    val (_, out) =
      WideJoin.broadcastLeft(Seq(probe), Seq(build), decimalLeftFields, decimalRightFields, 0, 0)
    decimalRows(out) shouldBe Seq(
      (Some(200L), Some(200), Some(20)),
      (Some(100L), Some(100), Some(10)),
      (Some(300L), Some(300), None),
      (None, Some(50), None),
    )
  }

  it should "carry string payloads and keep unmatched build strings absent" in {
    val build = stringBatch(Seq((Some(1), Some("one")), (Some(2), None)))
    val probe = stringBatch(
      Seq((Some(9), Some("nine")), (Some(1), Some("uno")), (Some(2), Some("dos"))),
    )
    val (_, out) =
      WideJoin.broadcastLeft(Seq(probe), Seq(build), stringLeftFields, stringRightFields, 0, 0)
    stringRows(out) shouldBe Seq(
      (Some(1), Some("uno"), Some("one")),
      (Some(2), Some("dos"), None),
      (Some(9), Some("nine"), None),
    )
  }

  it should "keep matched build payloads absent when the whole build column is absent" in {
    val build = stringBatch(Seq((Some(1), None), (Some(2), None)))
    val probe = stringBatch(Seq((Some(1), Some("uno")), (Some(9), Some("nine"))))
    val (_, out) =
      WideJoin.broadcastLeft(Seq(probe), Seq(build), stringLeftFields, stringRightFields, 0, 0)
    stringRows(out) shouldBe Seq(
      (Some(1), Some("uno"), None),
      (Some(9), Some("nine"), None),
    )
  }

  it should "carry binary payloads and keep unmatched build bytes absent" in {
    val build = binaryBatch(
      Seq((Some(1), Some(Array[Byte](1, 2))), (Some(2), Some(Array[Byte](3)))),
    )
    val probe = intBatch(Seq((Some(9), Some(900)), (Some(2), Some(200)), (Some(1), Some(100))))
    val (_, out) =
      WideJoin.broadcastLeft(Seq(probe), Seq(build), binaryLeftFields, binaryRightFields, 0, 0)
    binaryRows(out) shouldBe Seq(
      (Some(2), Some(200), Some(Seq[Byte](3))),
      (Some(1), Some(100), Some(Seq[Byte](1, 2))),
      (Some(9), Some(900), None),
    )
  }

  it should "preserve every probe row when the build side is empty" in {
    val probe = intBatch(Seq((Some(1), Some(100)), (None, Some(50)), (Some(2), Some(200))))
    val (_, out) =
      WideJoin.broadcastLeft(
        Seq(probe),
        Seq(intBatch(Seq.empty)),
        intLeftFields,
        intRightFields,
        0,
        0,
      )
    intRows(out) shouldBe Seq(
      (Some(1), Some(100), None),
      (None, Some(50), None),
      (Some(2), Some(200), None),
    )
  }

  it should "return one empty batch per partition for an empty probe through hashLeft" in {
    val (_, out) = WideJoin.hashLeft(
      Seq(intBatch(Seq.empty)),
      Seq(intBatch(Seq((Some(1), Some(10))))),
      intLeftFields,
      intRightFields,
      0,
      0,
      2,
      EngineConfig.get,
    )
    out.length shouldBe 2
    out.forall(_.length == 0) shouldBe true
  }

  it should "return a single empty batch for an empty probe through broadcastLeft" in {
    val (_, out) =
      WideJoin.broadcastLeft(
        Seq(intBatch(Seq.empty)),
        Seq(intBatch(Seq((Some(1), Some(10))))),
        intLeftFields,
        intRightFields,
        0,
        0,
      )
    out.length shouldBe 0
    out.columns.length shouldBe 3
  }

  it should "agree with the broadcast result through hashLeft without spill" in {
    val build = intBatch(Seq((Some(1), Some(10)), (Some(1), Some(11)), (Some(2), Some(20))))
    val probes = Seq(
      intBatch(Seq((Some(1), Some(100)), (Some(3), Some(30)))),
      intBatch(Seq((None, Some(50)), (Some(2), Some(200)))),
    )
    val (_, hashed) = WideJoin.hashLeft(
      probes,
      Seq(build),
      intLeftFields,
      intRightFields,
      0,
      0,
      2,
      EngineConfig.get,
    )
    hashed.flatMap(intRows).sorted shouldBe Seq(
      (Some(1), Some(100), Some(10)),
      (Some(1), Some(100), Some(11)),
      (Some(3), Some(30), None),
      (None, Some(50), None),
      (Some(2), Some(200), Some(20)),
    ).sorted
  }

  it should "agree with the broadcast result through hashLeft with spill" in {
    val build = intBatch(Seq((Some(1), Some(10)), (Some(1), Some(11)), (Some(2), Some(20))))
    val probes = Seq(
      intBatch(Seq((Some(1), Some(100)), (Some(3), Some(30)))),
      intBatch(Seq((None, Some(50)), (Some(2), Some(200)))),
    )
    val (_, spilled) = WideJoin.hashLeft(
      probes,
      Seq(build),
      intLeftFields,
      intRightFields,
      0,
      0,
      2,
      EngineConfig.get.copy(spillEnabled = true),
    )
    spilled.flatMap(intRows).sorted shouldBe Seq(
      (Some(1), Some(100), Some(10)),
      (Some(1), Some(100), Some(11)),
      (Some(3), Some(30), None),
      (None, Some(50), None),
      (Some(2), Some(200), Some(20)),
    ).sorted
  }
