package com.ewoodbury.scarlet.sql.internal

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Outer joins that give every column of both sides, the left ones first. The engine has a left
 * join that drops the right key. A right join is that one with the sides exchanged. A full join is
 * the left join, and then the right rows that match nothing.
 *
 * Keys are pairs at the same places of `leftKeys` and `rightKeys`, and a row matches when all of
 * them are equal.
 */
private[sql] object SqlOuterJoin:

  /** An inner join that keeps the right key too. */
  def inner(
      leftRows: Dataset[Row],
      rightRows: Dataset[Row],
      leftKey: Int,
      rightKey: Int,
  ): Dataset[Row] =
    val dropped = SqlConvert.fieldsOf(rightRows).size
    SqlRel.join(leftRows, withKeyCopy(rightRows, rightKey), leftKey, dropped)

  def left(
      left: Dataset[Row],
      right: Dataset[Row],
      leftKeys: Vector[Int],
      rightKeys: Vector[Int],
  ): Dataset[Row] =
    val copied = rightKeys.headOption.fold(right)(withKeyCopy(right, _))
    val dropped = SqlConvert.fieldsOf(right).size
    SqlRel.leftJoin(left, copied, leftKeys, dropped +: rightKeys.drop(1))

  def right(
      leftRows: Dataset[Row],
      rightRows: Dataset[Row],
      leftKeys: Vector[Int],
      rightKeys: Vector[Int],
  ): Dataset[Row] =
    val turned = left(rightRows, leftRows, rightKeys, leftKeys)
    val width = SqlConvert.fieldsOf(rightRows).size
    val (own, other) = SqlConvert.fieldsOf(turned).map(_.name).zipWithIndex.splitAt(width)
    SqlRel.project(turned, (other ++ own).map((name, at) => (at, name)))

  def full(
      leftRows: Dataset[Row],
      rightRows: Dataset[Row],
      leftKeys: Vector[Int],
      rightKeys: Vector[Int],
  ): Dataset[Row] =
    val matched = left(leftRows, rightRows, leftKeys, rightKeys)
    val turned = right(leftRows, rightRows, leftKeys, rightKeys)
    // A match has a left key, because null keys match nothing.
    val alone = leftKeys.headOption.fold(turned) { key =>
      val fields = SqlConvert.fieldsOf(turned)
      val flagged = SqlRel.compute(turned, ColumnExpr.IsNull(key), "unmatched#")
      val kept = SqlRel.filter(
        flagged,
        fields.size,
        ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)),
      )
      SqlRel.project(kept, fields.zipWithIndex.map((field, at) => (at, field.name)))
    }
    matched.union(alone)

  /**
   * The rows with a copy of the key where the key was, and the key itself last, under a name no
   * query can write. The join drops that one, and the copy is null on an unmatched row like the
   * columns beside it. The copy is a case, because a project may list a column only once.
   */
  def withKeyCopy(rows: Dataset[Row], key: Int): Dataset[Row] =
    val fields = SqlConvert.fieldsOf(rows)
    val name = fields.lift(key).map(_.name).getOrElse("")
    val absent = rows.compute(ColumnExpr.IsNull(key), s"$name#null")
    val copied =
      absent.compute(ColumnExpr.Case(fields.size, None, Some(key)), s"$name#copy")
    val spec = fields.zipWithIndex.map { (field, ordinal) =>
      (if ordinal == key then fields.size + 1 else ordinal, field.name)
    }
    SqlRel.project(copied, spec :+ (key, s"$name#key"))
