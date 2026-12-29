package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/**
 * [[DirectScatter]] copies batches in parallel into shared part buffers. The result must not
 * depend on the worker count, and must keep the input order inside each part.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.SeqApply", "org.wartremover.warts.IterableOps"),
)
class TestParallelScatterLead extends AnyFlatSpec with Matchers:

  private val Parts = 7

  private def batch(seed: Int, rows: Int, nulls: Boolean): ColumnBatch =
    val random = new scala.util.Random(seed)
    def some[A](value: => A): Option[A] =
      if nulls && random.nextInt(5) == 0 then None else Some(value)
    val columns = Vector[Column](
      Int32Column.fromNullable(Seq.fill(rows)(some(random.nextInt()))),
      Int64Column.fromNullable(Seq.fill(rows)(some(random.nextLong()))),
      Float64Column.fromNullable(Seq.fill(rows)(some(random.nextDouble()))),
      BoolColumn.fromNullable(Seq.fill(rows)(some(random.nextBoolean()))),
      DictUtf8Column.fromNullable(Seq.fill(rows)(some(s"s${random.nextInt(300)}"))),
      Int32Column.withAbsence(
        Array.fill(rows)(random.nextInt()),
        Validity.allValid(rows),
        Validity.pack(rows, row => nulls && row % 3 == 0),
        rows,
      ),
    )
    new ColumnBatch(columns.map(_.logicalType), columns, rows)

  private def cell(column: Column, row: Int): String =
    if !column.isValid(row) then "null"
    else
      column match
        case c: Int32Column => s"${c.values(row)}/${c.isAbsent(row)}"
        case c: Int64Column => c.values(row).toString
        case c: Float64Column => c.values(row).toString
        case c: BoolColumn => c.values(row).toString
        case c: DictUtf8Column => c.dictionary(c.codes(row))
        case other => fail(s"unexpected column $other")

  private def rowsOf(batch: ColumnBatch): Vector[Vector[String]] =
    Vector.tabulate(batch.length)(row => batch.columns.map(cell(_, row)).toVector)

  private def dest(batch: ColumnBatch): (Array[Int], Array[Int]) =
    val to = Array.tabulate(batch.length)(row => row * 31 % (Parts + 1) - 1)
    (to, Array.tabulate(Parts)(part => to.count(_ == part)))

  private def expected(batches: Vector[ColumnBatch]): Vector[Vector[Vector[String]]] =
    Vector.tabulate(Parts) { part =>
      batches.flatMap { one =>
        val to = dest(one)._1
        rowsOf(one).zipWithIndex.collect { case (cells, row) if to(row) == part => cells }
      }
    }

  "A parallel scatter" should "keep rows, order, nulls, and dictionaries at any width" in {
    for nulls <- Seq(false, true) do
      // Sizes that leave part ranges inside one validity word, and an empty batch.
      val batches =
        Vector(5000, 1, 0, 63, 4097, 129, 3000).zipWithIndex.map((n, i) => batch(i, n, nulls))
      val want = expected(batches)
      val runs =
        Seq(1, 2, 8).map(width => DirectScatter.directPublish(batches, Parts, width)(dest))
      runs.foreach { parts => parts.map(rowsOf) shouldBe want }
      val dictionaries = runs.map(_.map(_.columns(4)).collect { case c: DictUtf8Column =>
        c.dictionary.toVector
      })
      dictionaries.distinct.size shouldBe 1
      dictionaries.head.zip(want).foreach { (dictionary, rows) =>
        dictionary shouldBe rows.map(_(4)).filter(_ != "null").distinct
      }
  }

  it should "scatter only the selected rows" in {
    val batches = Vector(6000, 5000).zipWithIndex.map((n, i) => batch(i + 20, n, nulls = true))
    val selected = batches.map { one =>
      val rows = Array.tabulate(one.length)(identity).filter(_ % 2 == 1)
      Selected(one, rows, rows.length)
    }
    def slots(one: Selected): (Array[Int], Array[Int]) =
      val to = Array.tabulate(one.count)(_ % Parts)
      (to, Array.tabulate(Parts)(part => to.count(_ == part)))
    val out = DirectScatter.directPublishSelected(selected, Parts, 8)(slots)
    out.zipWithIndex.foreach { (part, index) =>
      rowsOf(part) shouldBe selected.flatMap { one =>
        val cells = rowsOf(one.batch)
        (0 until one.count).filter(_ % Parts == index).map(slot => cells(one.rows(slot)))
      }
    }
  }
