package com.ewoodbury.scarlet.columnar

import scala.reflect.ClassTag

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.Measure
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/**
 * [[WideGroupText]]'s dense group-id table: thousands of groups over several batches (many table
 * and group-storage grows), a fresh dictionary per batch, null and empty keys for every key kind,
 * and measures on int, long, double and string columns. Expected rows come from a plain Map model
 * over the same input rows, not from the engine. Output order is checked against an independent
 * model of the old hash-slot algorithm.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
final class TestWideGroupSlotTable extends AnyFlatSpec with Matchers:

  private enum Val:
    case Num(value: Long)
    case Real(value: Double)
    case Text(value: String)
    case Bytes(value: Vector[Byte])
    case Uuid(msb: Long, lsb: Long)

  private type Row = Vector[Option[Val]]

  private def at[A](values: Vector[A], index: Int): A =
    values.lift(index).getOrElse(fail(s"index $index outside ${values.size}"))

  private def batchOf(columns: Vector[Column], n: Int): ColumnBatch =
    new ColumnBatch(columns.map(_.logicalType), columns, n)

  private def columnOf(kind: ColumnKind, rows: Vector[Row], ordinal: Int): Column =
    kind match
      case ColumnKind.Int32 =>
        Int32Column.fromNullable(
          rows.map(r =>
            at(r, ordinal).map {
              case Val.Num(v) => v.toInt
              case other => fail(s"int column got $other")
            },
          ),
        )
      case ColumnKind.Int64 =>
        Int64Column.fromNullable(
          rows.map(r =>
            at(r, ordinal).map {
              case Val.Num(v) => v
              case other => fail(s"long column got $other")
            },
          ),
        )
      case ColumnKind.Float64 =>
        Float64Column.fromNullable(
          rows.map(r =>
            at(r, ordinal).map {
              case Val.Real(v) => v
              case other => fail(s"double column got $other")
            },
          ),
        )
      case ColumnKind.Utf8 =>
        DictUtf8Column.fromNullable(
          rows.map(r =>
            at(r, ordinal).map {
              case Val.Text(v) => v
              case other => fail(s"text column got $other")
            },
          ),
        )
      case ColumnKind.Binary =>
        val present = rows.map(r => at(r, ordinal).isDefined).toArray
        val byteRows = rows.map(r =>
          at(r, ordinal).map {
            case Val.Bytes(v) => v
            case other => fail(s"binary column got $other")
          },
        )
        val offsets = new Array[Int](rows.size + 1)
        var total = 0
        var i = 0
        while i < rows.size do
          total += byteRows.lift(i).flatten.map(_.size).getOrElse(0)
          offsets(i + 1) = total
          i += 1
        BinaryColumn.of(
          offsets,
          byteRows.flatMap(_.getOrElse(Vector.empty[Byte])).toArray,
          Validity.pack(rows.size, r => present(r)),
          rows.size,
        )
      case ColumnKind.Uuid =>
        val msbs = rows
          .map(r =>
            at(r, ordinal)
              .map {
                case Val.Uuid(msb, _) => msb
                case other => fail(s"uuid column got $other")
              }
              .getOrElse(0L),
          )
          .toArray
        val lssbs = rows
          .map(r =>
            at(r, ordinal)
              .map {
                case Val.Uuid(_, lsb) => lsb
                case other => fail(s"uuid column got $other")
              }
              .getOrElse(0L),
          )
          .toArray
        UuidColumn.of(
          msbs,
          lssbs,
          Validity.pack(rows.size, r => at(rows, r).lift(ordinal).flatten.isDefined),
          rows.size,
        )
      case other => fail(s"test builder has no column for $other")

  /** Builds one batch per chunk, so every batch gets its own dictionary. */
  private def batchesOf(
      fields: Vector[ColumnField],
      rows: Seq[Row],
      chunk: Int,
  ): Seq[ColumnBatch] =
    rows
      .grouped(chunk)
      .map { part =>
        val partRows = part.toVector
        batchOf(
          fields.zipWithIndex.map { (field, ordinal) => columnOf(field.kind, partRows, ordinal) },
          partRows.size,
        )
      }
      .toVector

  private def run(
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      batches: Seq[ColumnBatch],
  ): Vector[Vector[Option[Val]]] =
    val (out, batch) = WideGroup
      .listed(batches, fields, keys, measures)
      .getOrElse(
        fail(s"listed declined for keys $keys measures $measures"),
      )
    (0 until batch.length).map { row =>
      out.indices.map { ordinal =>
        WideBatch.cellAt(batch, out, ordinal, row) match
          case Cell.Null => None
          case Cell.Int32(v) => Some(Val.Num(v.toLong))
          case Cell.Int64(v) => Some(Val.Num(v))
          case Cell.Float64(v) => Some(Val.Real(v))
          case Cell.Float32(v) => Some(Val.Real(v.toDouble))
          case Cell.Utf8(v) => Some(Val.Text(v))
          case Cell.Binary(v) => Some(Val.Bytes(v.toArray.toVector))
          case Cell.Uuid(msb, lsb) => Some(Val.Uuid(msb, lsb))
          case other => fail(s"unexpected output cell $other")
      }.toVector
    }.toVector

  private case class Acc(
      var count: Long,
      var present: Array[Long],
      var sums: Array[Option[Val]],
      var mins: Array[Option[Val]],
      var maxs: Array[Option[Val]],
  )

  private def sourceOf(measure: Measure): Int = measure match
    case Measure.Sum(s) => s
    case Measure.Min(s) => s
    case Measure.Max(s) => s
    case Measure.Present(s) => s
    case Measure.Distinct(s) => fail(s"model has no Distinct, got $s")
    case Measure.StdDev(s, _) => s
    case Measure.Variance(s, _) => s
    case Measure.Pick(s, _, _) => fail(s"model has no Pick, got $s")
    case Measure.StringAgg(s, _, _) => fail(s"model has no StringAgg, got $s")
    case Measure.Quantile(s, _, _, _, _) => fail(s"model has no Quantile, got $s")

  private def less(left: Val, right: Val): Boolean = (left, right) match
    case (Val.Num(a), Val.Num(b)) => a < b
    case (Val.Real(a), Val.Real(b)) => a < b
    case (Val.Text(a), Val.Text(b)) => a.compareTo(b) < 0
    case _ => fail(s"model cannot order $left and $right")

  private def addSum(current: Option[Val], value: Val): Option[Val] = current match
    case None => Some(value)
    case Some(Val.Num(prev)) =>
      value match
        case Val.Num(next) => Some(Val.Num(prev + next))
        case other => fail(s"sum of non-numeric $other")
    case Some(Val.Real(prev)) =>
      value match
        case Val.Real(next) => Some(Val.Real(prev + next))
        case other => fail(s"sum of non-numeric $other")
    case Some(other) => fail(s"sum of non-numeric $other")

  /** Plain Map model of `listed` for Sum, Min, Max and Present, in output order. */
  private def model(
      keys: Vector[Int],
      measures: Vector[Measure],
      rows: Seq[Row],
  ): Vector[Vector[Option[Val]]] =
    val groups = rows.foldLeft(Map.empty[Vector[Option[Val]], Acc]) { (groups, row) =>
      val key = keys.map(k => at(row, k))
      {
        val acc = groups.getOrElse(
          key,
          Acc(
            0L,
            Array.fill(measures.size)(0L),
            Array.fill(measures.size)(None),
            Array.fill(measures.size)(None),
            Array.fill(measures.size)(None),
          ),
        )
        acc.count += 1L
        measures.zipWithIndex.foreach { (measure, mi) =>
          at(row, sourceOf(measure)).foreach { value =>
            acc.present(mi) += 1L
            measure match
              case Measure.Sum(_) => acc.sums(mi) = addSum(acc.sums(mi), value)
              case Measure.Min(_) =>
                if acc.mins(mi).isEmpty || less(value, acc.mins(mi).get) then
                  acc.mins(mi) = Some(value)
              case Measure.Max(_) =>
                if acc.maxs(mi).isEmpty || less(acc.maxs(mi).get, value) then
                  acc.maxs(mi) = Some(value)
              case _ => ()
          }
        }
        groups.updated(key, acc)
      }
    }
    groups.map { (key, acc) =>
      key ++ Vector(Some(Val.Num(acc.count))) ++ measures.zipWithIndex.map { (measure, at) =>
        measure match
          case Measure.Sum(_) => acc.sums(at)
          case Measure.Min(_) => acc.mins(at)
          case Measure.Max(_) => acc.maxs(at)
          case Measure.Present(_) => Some(Val.Num(acc.present(at)))
          case Measure.Distinct(_) => fail("model has no Distinct")
          case Measure.StdDev(_, _) | Measure.Variance(_, _) =>
            fail("model has no spread")
          case Measure.Pick(_, _, _) => fail("model has no Pick")
          case Measure.StringAgg(_, _, _) => fail("model has no StringAgg")
          case Measure.Quantile(_, _, _, _, _) => fail("model has no Quantile")
      }
    }.toVector

  private def check(
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      rows: Seq[Row],
      chunk: Int,
  ): Unit =
    run(fields, keys, measures, batchesOf(fields, rows, chunk)).toSet shouldBe
      model(keys, measures, rows).toSet

  private val intTextFields = Vector(
    ColumnField("k", ColumnKind.Int32),
    ColumnField("t", ColumnKind.Utf8),
    ColumnField("v", ColumnKind.Int32),
    ColumnField("big", ColumnKind.Int64),
  )

  "a single string key" should "group thousands of groups over several batches and dictionaries" in {
    val fields = Vector(
      ColumnField("t", ColumnKind.Utf8),
      ColumnField("v", ColumnKind.Int32),
      ColumnField("d", ColumnKind.Float64),
    )
    val rows = (0 until 6000).map { i =>
      Vector[Option[Val]](
        if i % 29 == 0 then None else Some(Val.Text(if i % 41 == 0 then "" else s"k${i % 1500}")),
        if i % 7 == 0 then None else Some(Val.Num((i * 7919) % 2001 - 1000)),
        if i % 11 == 0 then None else Some(Val.Real((i % 40).toDouble - 20.0)),
      )
    }
    check(
      fields,
      Vector(0),
      Vector(Measure.Sum(1), Measure.Min(1), Measure.Max(1), Measure.Present(2), Measure.Sum(2)),
      rows,
      400,
    )
  }

  it should "group with one measure side only" in {
    val rows = (0 until 3000).map { i =>
      Vector[Option[Val]](
        Some(Val.Text(s"s${i % 900}")),
        if i % 5 == 0 then None else Some(Val.Num(i.toLong - 1000L)),
      )
    }
    check(
      Vector(ColumnField("t", ColumnKind.Utf8), ColumnField("big", ColumnKind.Int64)),
      Vector(0),
      Vector(Measure.Sum(1)),
      rows,
      333,
    )
  }

  "multi-key int and string" should "group thousands of groups with several measure sides" in {
    val rows = (0 until 8000).map { i =>
      Vector[Option[Val]](
        if i % 31 == 0 then None else Some(Val.Num(i % 97)),
        if i % 23 == 0 then None else Some(Val.Text(s"t${i % 53}")),
        if i % 7 == 0 then None else Some(Val.Num((i * 31) % 101 - 50)),
        if i % 5 == 0 then None else Some(Val.Num((i.toLong % 89) - 40L)),
      )
    }
    check(
      intTextFields,
      Vector(0, 1),
      Vector(
        Measure.Sum(2),
        Measure.Min(2),
        Measure.Max(3),
        Measure.Present(3),
        Measure.Sum(3),
      ),
      rows,
      500,
    )
  }

  it should "group three keys, int, long and string" in {
    val fields = Vector(
      ColumnField("a", ColumnKind.Int32),
      ColumnField("b", ColumnKind.Int64),
      ColumnField("t", ColumnKind.Utf8),
      ColumnField("v", ColumnKind.Int32),
    )
    val rows = (0 until 5000).map { i =>
      Vector[Option[Val]](
        if i % 17 == 0 then None else Some(Val.Num(i % 61)),
        if i % 19 == 0 then None else Some(Val.Num((i % 43).toLong)),
        if i % 13 == 0 then None else Some(Val.Text(s"u${i % 29}")),
        if i % 3 == 0 then None else Some(Val.Num(i % 17 - 8)),
      )
    }
    check(
      fields,
      Vector(0, 1, 2),
      Vector(Measure.Sum(3), Measure.Max(3), Measure.Present(3)),
      rows,
      300,
    )
  }

  "null keys" should "keep a null part without a binary or uuid key" in {
    val rows = Seq[Row](
      Vector(Some(Val.Num(1)), Some(Val.Text("a")), Some(Val.Num(10))),
      Vector(None, Some(Val.Text("a")), Some(Val.Num(20))),
      Vector(Some(Val.Num(1)), None, Some(Val.Num(30))),
      Vector(Some(Val.Num(1)), Some(Val.Text("a")), Some(Val.Num(40))),
      Vector(Some(Val.Num(2)), Some(Val.Text("")), Some(Val.Num(50))),
    )
    check(intTextFields.take(3), Vector(0, 1), Vector(Measure.Sum(2), Measure.Present(2)), rows, 2)
  }

  it should "keep a null group for a binary key, distinct from the empty binary" in {
    val fields = Vector(
      ColumnField("b", ColumnKind.Binary),
      ColumnField("k", ColumnKind.Int32),
      ColumnField("v", ColumnKind.Int32),
    )
    val rows = Seq[Row](
      Vector(Some(Val.Bytes(Vector[Byte](1, 2))), Some(Val.Num(1)), Some(Val.Num(10))),
      Vector(None, Some(Val.Num(1)), Some(Val.Num(20))),
      Vector(Some(Val.Bytes(Vector.empty[Byte])), Some(Val.Num(1)), Some(Val.Num(30))),
      Vector(Some(Val.Bytes(Vector[Byte](1, 2))), None, Some(Val.Num(40))),
      Vector(None, Some(Val.Num(1)), Some(Val.Num(50))),
      Vector(Some(Val.Bytes(Vector[Byte](1, 2))), Some(Val.Num(1)), Some(Val.Num(60))),
    )
    check(fields, Vector(0, 1), Vector(Measure.Sum(2)), rows, 2)
  }

  it should "keep a null group for a uuid key, distinct from the zero uuid" in {
    val fields = Vector(
      ColumnField("u", ColumnKind.Uuid),
      ColumnField("v", ColumnKind.Int64),
    )
    val rows = Seq[Row](
      Vector(Some(Val.Uuid(1L, 2L)), Some(Val.Num(10L))),
      Vector(None, Some(Val.Num(20L))),
      Vector(Some(Val.Uuid(0L, 0L)), Some(Val.Num(30L))),
      Vector(None, Some(Val.Num(40L))),
      Vector(Some(Val.Uuid(1L, 2L)), None),
    )
    check(fields, Vector(0), Vector(Measure.Sum(1), Measure.Present(1)), rows, 2)
  }

  it should "keep an empty string distinct from a null string beside a binary key" in {
    val fields = Vector(
      ColumnField("b", ColumnKind.Binary),
      ColumnField("t", ColumnKind.Utf8),
      ColumnField("v", ColumnKind.Int32),
    )
    val rows = Seq[Row](
      Vector(Some(Val.Bytes(Vector[Byte](9))), Some(Val.Text("")), Some(Val.Num(1))),
      Vector(Some(Val.Bytes(Vector[Byte](9))), None, Some(Val.Num(2))),
      Vector(Some(Val.Bytes(Vector[Byte](9))), Some(Val.Text("a")), Some(Val.Num(3))),
      Vector(None, Some(Val.Text("")), Some(Val.Num(4))),
      Vector(None, None, Some(Val.Num(5))),
    )
    check(fields, Vector(0, 1), Vector(Measure.Sum(2)), rows, 2)
  }

  "string measures" should "take min and max on a string column with nulls" in {
    val fields = Vector(
      ColumnField("t", ColumnKind.Utf8),
      ColumnField("m", ColumnKind.Utf8),
      ColumnField("v", ColumnKind.Int32),
    )
    val rows = (0 until 4000).map { i =>
      Vector[Option[Val]](
        Some(Val.Text(s"k${i % 300}")),
        if i % 6 == 0 then None
        else Some(Val.Text(if i % 9 == 0 then "" else s"m${(i * 7) % 31}")),
        if i % 4 == 0 then None else Some(Val.Num(i % 23 - 11)),
      )
    }
    check(
      fields,
      Vector(0),
      Vector(Measure.Min(1), Measure.Max(1), Measure.Present(1), Measure.Sum(2)),
      rows,
      250,
    )
  }

  "empty input" should "give no groups, and all-null keys give one null group" in {
    val fields = Vector(ColumnField("t", ColumnKind.Utf8), ColumnField("v", ColumnKind.Int32))
    run(fields, Vector(0), Vector(Measure.Sum(1)), Seq.empty) shouldBe Vector
      .empty[Vector[Option[Val]]]
    val rows = (0 until 20).map(_ => Vector[Option[Val]](None, Some(Val.Num(1))))
    run(fields, Vector(0), Vector(Measure.Sum(1)), batchesOf(fields, rows, 7)) shouldBe Vector(
      Vector[Option[Val]](None, Some(Val.Num(20)), Some(Val.Num(20))),
    )
  }

  // Independent model of the old hash-slot algorithm: cap 16, grow at 70% load before a probe,
  // reinsert old slots in slot order, emit in slot order.
  private def oldOrder[A: ClassTag](rows: Seq[A], hashOf: A => Int): Vector[A] =
    var cap = 16
    var table = new Array[Int](cap)
    var hashes = new Array[Int](cap)
    var stored = new Array[A](cap)
    var size = 0
    def grow(): Unit =
      val oldCap = cap
      val oldTable = table
      val oldHashes = hashes
      val oldStored = stored
      cap *= 2
      table = new Array[Int](cap)
      hashes = new Array[Int](cap)
      stored = new Array[A](cap)
      var index = 0
      while index < oldCap do
        if oldTable(index) != 0 then
          var at = oldHashes(index) & (cap - 1)
          while table(at) != 0 do at = (at + 1) & (cap - 1)
          table(at) = 1
          hashes(at) = oldHashes(index)
          stored(at) = oldStored(index)
        index += 1
    rows.foreach { key =>
      val hash = hashOf(key)
      if (size + 1) * 10 > cap * 7 then grow()
      var index = hash & (cap - 1)
      while table(index) != 0 && !(hashes(index) == hash && stored(index) == key) do
        index = (index + 1) & (cap - 1)
      if table(index) == 0 then
        table(index) = 1
        hashes(index) = hash
        stored(index) = key
        size += 1
    }
    (0 until cap).filter(i => table(i) != 0).map(i => stored(i)).toVector

  private def mixed(text: String): Int =
    val spread = text.hashCode * 0x9e3779b1
    spread ^ (spread >>> 16)

  "output order" should "match the old hash-slot order for a string key over several grows" in {
    val fields = Vector(ColumnField("t", ColumnKind.Utf8), ColumnField("v", ColumnKind.Int32))
    val keys = (0 until 300).map(i => s"key-${(i * 37) % 300}").toVector
    val rows = keys.flatMap { key =>
      Vector(
        Vector[Option[Val]](Some(Val.Text(key)), Some(Val.Num(1))),
        Vector(Some(Val.Text(key)), Some(Val.Num(2))),
      )
    }
    val got = run(fields, Vector(0), Vector(Measure.Sum(1)), batchesOf(fields, rows, 50))
    got.map(r => at(r, 0)) shouldBe oldOrder(keys, key => mixed(key)).map(k => Some(Val.Text(k)))
  }

  it should "match the old hash-slot order for an int and string key over several grows" in {
    val fields = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("t", ColumnKind.Utf8),
      ColumnField("v", ColumnKind.Int32),
    )
    val keys = (0 until 250).map(i => (i % 31, s"s${(i * 13) % 250}")).toVector
    val rows = keys.map { (k, t) =>
      Vector[Option[Val]](Some(Val.Num(k)), Some(Val.Text(t)), Some(Val.Num(1)))
    }
    val hashOf: ((Int, String)) => Int = { (k, t) =>
      ColumnHash.mixLong(k.toLong) ^ Integer.rotateLeft(mixed(t), 13)
    }
    val got = run(fields, Vector(0, 1), Vector(Measure.Sum(2)), batchesOf(fields, rows, 40))
    got.map(r => (at(r, 0).get, at(r, 1).get)) shouldBe oldOrder(keys, hashOf).map { (k, t) =>
      (Val.Num(k.toLong), Val.Text(t))
    }
  }

  it should "probe past hash collisions and keep every group" in {
    val fields = Vector(ColumnField("t", ColumnKind.Utf8), ColumnField("v", ColumnKind.Int64))
    val rows = (0 until 500).map { i =>
      Vector[Option[Val]](Some(Val.Text(s"c$i")), Some(Val.Num(i.toLong)))
    }
    val got = run(fields, Vector(0), Vector(Measure.Sum(1)), batchesOf(fields, rows, 64))
    got.length shouldBe 500
    got.toSet shouldBe model(Vector(0), Vector(Measure.Sum(1)), rows).toSet
  }
