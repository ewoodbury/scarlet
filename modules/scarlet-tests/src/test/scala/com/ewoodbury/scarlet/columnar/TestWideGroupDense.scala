package com.ewoodbury.scarlet.columnar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Int and long group keys take direct `key - base` slots when the sampled key span is narrow and
 * hash otherwise. Both tables give the same groups: null keys fold into one null group, and a
 * null measure counts but leaves sum, min, and max alone. Spans that overflow a long, or a single
 * batch that is too wide, hash.
 */
final class TestWideGroupDense extends AnyFlatSpec with Matchers:

  private def cell(column: Column, row: Int): Option[Long] =
    if (!column.isValid(row)) then None
    else
      column match
        case c: Int32Column => Some(c.values(row).toLong)
        case c: Int64Column => Some(c.values(row))
        case other => fail(s"unexpected $other")

  private def rows(batch: ColumnBatch): Set[Vector[Option[Long]]] =
    (0 until batch.length).map(row => batch.columns.toVector.map(cell(_, row))).toSet

  private def expected(
      keys: Seq[Option[Long]],
      values: Seq[Option[Long]],
  ): Set[Vector[Option[Long]]] =
    keys
      .zip(values)
      .groupBy(_._1)
      .map { (key, group) =>
        val live = group.flatMap(_._2)
        Vector[Option[Long]](
          key,
          Some(group.size.toLong),
          live.reduceOption(_ + _),
          live.reduceOption(_ min _),
          live.reduceOption(_ max _),
        )
      }
      .toSet

  private def check(keys: Seq[Option[Long]], values: Seq[Option[Long]], longKey: Boolean): Unit =
    val n = keys.size
    val present = (seq: Seq[Option[Long]]) => Validity.packed(seq.map(_.nonEmpty).toArray)
    val keyColumn: Column =
      if (longKey) then Int64Column.of(keys.map(_.getOrElse(0L)).toArray, present(keys), n)
      else Int32Column.of(keys.map(_.getOrElse(0L).toInt).toArray, present(keys), n)
    val valueColumn = Int64Column.of(values.map(_.getOrElse(0L)).toArray, present(values), n)
    val half = n / 2
    def slice(from: Int, until: Int): ColumnBatch =
      val k: Column = keyColumn match
        case c: Int32Column =>
          Int32Column.of(
            c.values.slice(from, until),
            present(keys.slice(from, until)),
            until - from,
          )
        case c: Int64Column =>
          Int64Column.of(
            c.values.slice(from, until),
            present(keys.slice(from, until)),
            until - from,
          )
        case other => fail(s"unexpected $other")
      val v = Int64Column.of(
        valueColumn.values.slice(from, until),
        present(values.slice(from, until)),
        until - from,
      )
      new ColumnBatch(Vector(k.logicalType, v.logicalType), Vector(k, v), until - from)
    val fields = Vector(
      ColumnField("k", if (longKey) then ColumnKind.Int64 else ColumnKind.Int32),
      ColumnField("v", ColumnKind.Int64),
    )
    val (_, out) = WideGroup.aggregate(Seq(slice(0, half), slice(half, n)), fields, 0, 1)
    rows(out) shouldBe expected(keys, values)

  private val random = new scala.util.Random(7)

  private def data(n: Int, key: => Long): (Seq[Option[Long]], Seq[Option[Long]]) =
    val keys = Seq.fill(n)(if (random.nextInt(7) == 0) then None else Some(key))
    val values =
      Seq.fill(n)(
        if (random.nextInt(5) == 0) then None else Some(random.nextInt(1000).toLong - 500),
      )
    (keys, values)

  "WideGroup" should "match the reference on a narrow negative int key span (direct slots)" in {
    val (keys, values) = data(500, random.nextInt(40).toLong - 20)
    check(keys, values, longKey = false)
  }

  it should "match the reference on a wide int key span (hash)" in {
    val (keys, values) = data(500, random.nextInt().toLong)
    check(keys, values, longKey = false)
  }

  it should "match the reference on narrow and wide long keys, including the long extremes" in {
    val (narrow, nv) = data(500, random.nextInt(30).toLong + 1000000000000L)
    check(narrow, nv, longKey = true)
    val extremes =
      Seq(Some(Long.MinValue), Some(Long.MaxValue), None, Some(0L), Some(Long.MinValue))
    check(extremes, Seq(Some(1L), Some(2L), Some(3L), None, Some(5L)), longKey = true)
  }

  it should "match the reference when every key has the same low bits, as in a hash partition" in {
    Vector(2L, 3L, 8L, 24L, 1024L).foreach { step =>
      Vector(0L, 5L, -70001L).foreach { first =>
        val (keys, values) = data(6000, first + step * random.nextInt(4096 / step.toInt + 2))
        withClue(s"step $step from $first: ") {
          check(keys, values, longKey = false)
          check(keys, values, longKey = true)
          val present = keys.map(key => key.orElse(Some(first)))
          check(present, values, longKey = false)
        }
      }
    }
  }

  it should "take a key with other low bits after it is sized for keys that share them" in {
    val column = Int32Column.of(Array.tabulate(400)(_ * 8 - 800), Validity.allValid(400), 400)
    val table = new WideGroup.Keys(true, ColumnKind.Int64)
    table.keyColumn(column, 0, 400)
    val keys = Seq.tabulate(400)(_ * 8L - 800L) ++ Seq(-799L, 3L, 8L, 100000L, -800L, 3L)
    keys.foreach(key => table.add(key, true, key * 2L, true))
    rows(table.emit()) shouldBe
      expected(keys.map(Some(_)), keys.map(key => Some(key * 2L)))
  }

  it should "keep a null-key group alongside a single key, and emit one row when every key is null" in {
    check(
      Seq(None, None, Some(3L), Some(3L)),
      Seq(Some(1L), None, None, Some(4L)),
      longKey = false,
    )
    check(Seq(None, None), Seq(Some(1L), Some(2L)), longKey = true)
  }

  it should "rehash when a key the stride-64 sample skipped falls outside the direct window" in {
    val keys = Seq.tabulate(300)(row => Some(if (row == 1) then 1000000L else (row % 5).toLong))
    val values = Seq.tabulate(300)(row => if (row % 7 == 0) then None else Some(row.toLong))
    check(keys, values, longKey = false)
    check(keys, values, longKey = true)
    val low = Seq.tabulate(300)(row => Some(if (row == 3) then -1000000L else (row % 5).toLong))
    check(low, values, longKey = true)
  }

  it should "stay correct when a stride-skipped extreme sits between sampled blocks" in {
    val n = 5000
    val keys = Seq.tabulate(n)(row => Some(if (row == 100) then 1000000L else (row % 5).toLong))
    val values = Seq.tabulate(n)(row => if (row % 7 == 0) then None else Some(row.toLong))
    check(keys, values, longKey = false)
    check(keys, values, longKey = true)
    val low = Seq.tabulate(n)(row => Some(if (row == 100) then -1000000L else (row % 5).toLong))
    check(low, values, longKey = true)
  }

  it should "match the reference when sparse sampled keys pre-size and then grow past that size" in {
    val n = 3000
    val keys = Seq.tabulate(n) { row =>
      if (row % 7 == 0) then None
      else if (row % 64 == 0) then Some(0L)
      else Some(row.toLong + 1000000L)
    }
    val values = Seq.tabulate(n)(row => if (row % 5 == 0) then None else Some((row % 17).toLong))
    check(keys, values, longKey = true)
    val mixed = Seq.tabulate(n) { row =>
      if (row % 11 == 0) then None
      else if (row % 64 == 0) then Some(-3L)
      else Some((row % 400).toLong * 100000L - 5L)
    }
    check(mixed, values, longKey = true)
  }

  it should "keep direct slots correct for narrow long keys at either end of the long range" in {
    val values = Seq.tabulate(300)(row => if (row % 4 == 0) then None else Some(row.toLong))
    val atMin = Seq.tabulate(300)(row => Some(Long.MinValue + (row % 6).toLong))
    check(atMin, values, longKey = true)
    val atMax = Seq.tabulate(300)(row => Some(Long.MaxValue - (row % 6).toLong))
    check(atMax, values, longKey = true)
  }
