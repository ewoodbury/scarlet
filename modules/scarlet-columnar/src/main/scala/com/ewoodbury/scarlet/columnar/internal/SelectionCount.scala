package com.ewoodbury.scarlet.columnar.internal

import scala.annotation.tailrec

/**
 * Counting and summing over a stack of int-slot and int-pair steps on a two-column batch.
 *
 * The moved helpers back [[Selection.count]] and [[Selection.sumInt32]]; the filtering walk
 * (`applySelected`, `seed`, `restrict`) stays in [[Selection]]. Steps run in order and a failure
 * stops the row. A null int slot fails its step and does not call the predicate. An
 * [[Selection.Step.IntPair]] row calls its predicate only when both ordinals are present. When
 * every ordinal those steps read is dense on the range, the walk skips the per-row bit test.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object SelectionCount:

  /** Stand-in for an ordinal the steps do not read. The row loop never indexes it. */
  private val unusedInt32: Int32Column =
    Int32Column.of(Array.empty[Int], Validity.allValid(0), 0)

  private[scarlet] def requireCountSteps(stack: List[Selection.Step]): Unit =
    stack match
      case Nil => ()
      case Selection.Step.Int32(column, _) :: rest =>
        require(column == 0 || column == 1, s"count ordinal $column is not a pair column")
        requireCountSteps(rest)
      case Selection.Step.IntPair(_) :: rest =>
        requireCountSteps(rest)
      case _ :: rest =>
        require(false, "count steps are int slots or int pairs")
        requireCountSteps(rest)

  @tailrec
  private[scarlet] def ordinalMask(stack: List[Selection.Step], mask: Int = 0): Int =
    stack match
      case Nil => mask
      case Selection.Step.Int32(column, _) :: rest => ordinalMask(rest, mask | (1 << column))
      case Selection.Step.IntPair(_) :: rest => ordinalMask(rest, mask | 3)
      case _ :: rest => ordinalMask(rest, mask)

  private[scarlet] def columnIfRead(
      batch: ColumnBatch,
      mask: Int,
      bit: Int,
      ordinal: Int,
  ): Int32Column =
    if ((mask & bit) != 0) then Selection.int32At(batch, ordinal) else unusedInt32

  /** One [[Validity.rangePresent]] per ordinal named by `mask`. Unset bits are not read. */
  private[scarlet] def denseRange(
      batch: ColumnBatch,
      start: Int,
      length: Int,
      mask: Int,
  ): Boolean =
    ColumnHash.denseRange(batch, start, length, mask)

  private[scarlet] def tally(
      start: Int,
      length: Int,
      stack: List[Selection.Step],
      keyValues: Array[Int],
      keyWords: Array[Long],
      valueValues: Array[Int],
      valueWords: Array[Long],
      checkBits: Boolean,
  ): Long =
    stack match
      case Selection.Step.Int32(left, leftKeep) :: Selection.Step.Int32(right, rightKeep) :: Nil =>
        if (checkBits) then
          countTwoInt32Checked(
            start,
            length,
            left,
            leftKeep,
            right,
            rightKeep,
            keyValues,
            keyWords,
            valueValues,
            valueWords,
          )
        else
          countTwoInt32Dense(
            start,
            length,
            left,
            leftKeep,
            right,
            rightKeep,
            keyValues,
            valueValues,
          )
      case Selection.Step.Int32(ordinal, keep) :: Nil =>
        SlotFold.countOne(
          start,
          length,
          ordinal,
          keep,
          keyValues,
          keyWords,
          valueValues,
          valueWords,
          checkBits,
        )
      case Selection.Step.IntPair(keep) :: Nil =>
        SlotFold.countPair(
          start,
          length,
          keep,
          keyValues,
          keyWords,
          valueValues,
          valueWords,
          checkBits,
        )
      case _ =>
        if (checkBits) then
          countEachChecked(start, length, stack, keyValues, keyWords, valueValues, valueWords)
        else countEachDense(start, length, stack, keyValues, valueValues)

  private def countTwoInt32Dense(
      start: Int,
      length: Int,
      leftOrdinal: Int,
      leftKeep: ColumnKernel.Int32Predicate,
      rightOrdinal: Int,
      rightKeep: ColumnKernel.Int32Predicate,
      keyValues: Array[Int],
      valueValues: Array[Int],
  ): Long =
    val keepLeft = capturedInt(leftKeep)
    val keepRight = capturedInt(rightKeep)
    val leftValues = if (leftOrdinal == 0) keyValues else valueValues
    val rightValues = if (rightOrdinal == 0) keyValues else valueValues
    val end = start + length
    var row = start
    var total = 0L
    while (row < end) {
      if (keepLeft(leftValues(row)) && keepRight(rightValues(row))) then total += 1L
      row += 1
    }
    total

  /** One function for the row loop. A bare trait is wrapped once here, not once per row. */
  private def capturedInt(predicate: ColumnKernel.Int32Predicate): Int => Boolean =
    predicate match
      case direct: Selection.Int32Function => direct.call
      case other =>
        val fallback = other
        value => fallback(value)

  private def countTwoInt32Checked(
      start: Int,
      length: Int,
      leftOrdinal: Int,
      leftKeep: ColumnKernel.Int32Predicate,
      rightOrdinal: Int,
      rightKeep: ColumnKernel.Int32Predicate,
      keyValues: Array[Int],
      keyWords: Array[Long],
      valueValues: Array[Int],
      valueWords: Array[Long],
  ): Long =
    val leftValues = if (leftOrdinal == 0) keyValues else valueValues
    val leftWords = if (leftOrdinal == 0) keyWords else valueWords
    val rightValues = if (rightOrdinal == 0) keyValues else valueValues
    val rightWords = if (rightOrdinal == 0) keyWords else valueWords
    val end = start + length
    var row = start
    var total = 0L
    while (row < end) {
      if (
          Validity.isSet(leftWords, row) && leftKeep(leftValues(row)) &&
          Validity.isSet(rightWords, row) && rightKeep(rightValues(row))
        )
      then total += 1L
      row += 1
    }
    total

  private def countEachDense(
      start: Int,
      length: Int,
      stack: List[Selection.Step],
      keyValues: Array[Int],
      valueValues: Array[Int],
  ): Long =
    val end = start + length
    var row = start
    var total = 0L
    while (row < end) {
      if (keepsAllDense(stack, row, keyValues, valueValues)) then total += 1L
      row += 1
    }
    total

  private def countEachChecked(
      start: Int,
      length: Int,
      stack: List[Selection.Step],
      keyValues: Array[Int],
      keyWords: Array[Long],
      valueValues: Array[Int],
      valueWords: Array[Long],
  ): Long =
    val end = start + length
    var row = start
    var total = 0L
    while (row < end) {
      if (keepsAllChecked(stack, row, keyValues, keyWords, valueValues, valueWords)) then
        total += 1L
      row += 1
    }
    total

  private[scarlet] def addTally(
      start: Int,
      length: Int,
      stack: List[Selection.Step],
      keyValues: Array[Int],
      keyWords: Array[Long],
      valueValues: Array[Int],
      valueWords: Array[Long],
      checkBits: Boolean,
      measureValues: Array[Int],
      measureWords: Array[Long],
      skipMeasureNull: Boolean,
  ): Long =
    stack match
      case Selection.Step.Int32(left, leftKeep) :: Selection.Step.Int32(right, rightKeep) :: Nil =>
        sumTwo(
          start,
          length,
          left,
          leftKeep,
          right,
          rightKeep,
          keyValues,
          keyWords,
          valueValues,
          valueWords,
          checkBits,
          measureValues,
          measureWords,
          skipMeasureNull,
        )
      case Selection.Step.Int32(ordinal, keep) :: Nil =>
        SlotFold.sumOne(
          start,
          length,
          ordinal,
          keep,
          keyValues,
          keyWords,
          valueValues,
          valueWords,
          checkBits,
          measureValues,
          measureWords,
          skipMeasureNull,
        )
      case Selection.Step.IntPair(keep) :: Nil =>
        SlotFold.sumPair(
          start,
          length,
          keep,
          keyValues,
          keyWords,
          valueValues,
          valueWords,
          checkBits,
          measureValues,
          measureWords,
          skipMeasureNull,
        )
      case _ =>
        sumEach(
          start,
          length,
          stack,
          keyValues,
          keyWords,
          valueValues,
          valueWords,
          checkBits,
          measureValues,
          measureWords,
          skipMeasureNull,
        )

  private def sumTwo(
      start: Int,
      length: Int,
      leftOrdinal: Int,
      leftKeep: ColumnKernel.Int32Predicate,
      rightOrdinal: Int,
      rightKeep: ColumnKernel.Int32Predicate,
      keyValues: Array[Int],
      keyWords: Array[Long],
      valueValues: Array[Int],
      valueWords: Array[Long],
      checkBits: Boolean,
      measureValues: Array[Int],
      measureWords: Array[Long],
      skipMeasureNull: Boolean,
  ): Long =
    val leftValues = if (leftOrdinal == 0) keyValues else valueValues
    val rightValues = if (rightOrdinal == 0) keyValues else valueValues
    val leftWords = if (leftOrdinal == 0) keyWords else valueWords
    val rightWords = if (rightOrdinal == 0) keyWords else valueWords
    val keepLeft = capturedInt(leftKeep)
    val keepRight = capturedInt(rightKeep)
    val end = start + length
    var row = start
    var total = 0L
    if (!checkBits && skipMeasureNull) then
      while (row < end) {
        if (keepLeft(leftValues(row)) && keepRight(rightValues(row))) then
          total += measureValues(row).toLong
        row += 1
      }
    else if (!checkBits) then
      while (row < end) {
        if (
            keepLeft(leftValues(row)) && keepRight(rightValues(row)) &&
            Validity.isSet(measureWords, row)
          )
        then total += measureValues(row).toLong
        row += 1
      }
    else if (skipMeasureNull) then
      while (row < end) {
        if (
            Validity.isSet(leftWords, row) && keepLeft(leftValues(row)) &&
            Validity.isSet(rightWords, row) && keepRight(rightValues(row))
          )
        then total += measureValues(row).toLong
        row += 1
      }
    else
      while (row < end) {
        if (
            Validity.isSet(leftWords, row) && keepLeft(leftValues(row)) &&
            Validity.isSet(rightWords, row) && keepRight(rightValues(row)) &&
            Validity.isSet(measureWords, row)
          )
        then total += measureValues(row).toLong
        row += 1
      }
    total

  private def sumEach(
      start: Int,
      length: Int,
      stack: List[Selection.Step],
      keyValues: Array[Int],
      keyWords: Array[Long],
      valueValues: Array[Int],
      valueWords: Array[Long],
      checkBits: Boolean,
      measureValues: Array[Int],
      measureWords: Array[Long],
      skipMeasureNull: Boolean,
  ): Long =
    val end = start + length
    var row = start
    var total = 0L
    if (!checkBits && skipMeasureNull) then
      while (row < end) {
        if (keepsAllDense(stack, row, keyValues, valueValues)) then
          total += measureValues(row).toLong
        row += 1
      }
    else if (!checkBits) then
      while (row < end) {
        if (
            keepsAllDense(stack, row, keyValues, valueValues) &&
            Validity.isSet(measureWords, row)
          )
        then total += measureValues(row).toLong
        row += 1
      }
    else if (skipMeasureNull) then
      while (row < end) {
        if (keepsAllChecked(stack, row, keyValues, keyWords, valueValues, valueWords)) then
          total += measureValues(row).toLong
        row += 1
      }
    else
      while (row < end) {
        if (
            keepsAllChecked(stack, row, keyValues, keyWords, valueValues, valueWords) &&
            Validity.isSet(measureWords, row)
          )
        then total += measureValues(row).toLong
        row += 1
      }
    total

  @tailrec
  private def keepsAllDense(
      stack: List[Selection.Step],
      row: Int,
      keyValues: Array[Int],
      valueValues: Array[Int],
  ): Boolean =
    stack match
      case Nil => true
      case step :: rest =>
        if (keepsDense(step, row, keyValues, valueValues)) then
          keepsAllDense(rest, row, keyValues, valueValues)
        else false

  @tailrec
  private def keepsAllChecked(
      stack: List[Selection.Step],
      row: Int,
      keyValues: Array[Int],
      keyWords: Array[Long],
      valueValues: Array[Int],
      valueWords: Array[Long],
  ): Boolean =
    stack match
      case Nil => true
      case step :: rest =>
        if (keepsChecked(step, row, keyValues, keyWords, valueValues, valueWords)) then
          keepsAllChecked(rest, row, keyValues, keyWords, valueValues, valueWords)
        else false

  private def keepsDense(
      step: Selection.Step,
      row: Int,
      keyValues: Array[Int],
      valueValues: Array[Int],
  ): Boolean = step match
    case Selection.Step.Int32(ordinal, predicate) =>
      val values = if (ordinal == 0) keyValues else valueValues
      predicate(values(row))
    case Selection.Step.IntPair(predicate) =>
      predicate(keyValues(row), valueValues(row))
    case Selection.Step.Int64(_, _) | Selection.Step.Float64(_, _) | Selection.Step.Bool(_, _) |
        Selection.Step.Utf8(_, _) | Selection.Step.IntTriple(_, _) | Selection.Step.LongPair(_) |
        Selection.Step.StringPair(_) =>
      rejectedCountStep

  private def keepsChecked(
      step: Selection.Step,
      row: Int,
      keyValues: Array[Int],
      keyWords: Array[Long],
      valueValues: Array[Int],
      valueWords: Array[Long],
  ): Boolean = step match
    case Selection.Step.Int32(ordinal, predicate) =>
      val values = if (ordinal == 0) keyValues else valueValues
      val words = if (ordinal == 0) keyWords else valueWords
      Validity.isSet(words, row) && predicate(values(row))
    case Selection.Step.IntPair(predicate) =>
      Validity.isSet(keyWords, row) &&
      Validity.isSet(valueWords, row) &&
      predicate(keyValues(row), valueValues(row))
    case Selection.Step.Int64(_, _) | Selection.Step.Float64(_, _) | Selection.Step.Bool(_, _) |
        Selection.Step.Utf8(_, _) | Selection.Step.IntTriple(_, _) | Selection.Step.LongPair(_) |
        Selection.Step.StringPair(_) =>
      rejectedCountStep

  private def rejectedCountStep: Boolean =
    require(false, "count steps are int slots or int pairs")
    false
