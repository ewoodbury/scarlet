package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.*

/** Dictionary-coded evaluation of a pushed predicate, moved from ParquetPredicateEval. */
private[parquet] object ParquetCodedEval:

  private val False: Byte = ParquetPredicateEval.False
  private val True: Byte = ParquetPredicateEval.True
  private val Unknown: Byte = ParquetPredicateEval.Unknown

  /** Evaluates one row from dictionary codes instead of comparing strings per row. */
  private[parquet] trait CodedEval:
    def eval(row: Int): Byte

  /**
   * True when `predicate` may match a row whose columns have the given dictionaries. A chunk with
   * no matching dictionary entry and only dictionary-encoded data pages cannot match: a null row
   * never satisfies a comparison, and the supported forms are decided on dictionary entries.
   * Anything undecidable returns true, so a matching row is never skipped.
   */
  def dictionaryMayMatch(
      predicate: TablePredicate,
      dictionaries: Map[String, TextEntries],
  ): Boolean = predicate match
    case TablePredicate.Compare(column, op, value) =>
      value match
        case Cell.Utf8(constant) =>
          dictionaries.get(column) match
            case Some(entries) => entries.matching(op, constant).contains(true)
            case None => true
        case _ => true
    case TablePredicate.IsNull(_) | TablePredicate.IsNotNull(_) => true
    case TablePredicate.And(left, right) =>
      dictionaryMayMatch(left, dictionaries) && dictionaryMayMatch(right, dictionaries)
    case TablePredicate.Or(left, right) =>
      dictionaryMayMatch(left, dictionaries) || dictionaryMayMatch(right, dictionaries)
    case TablePredicate.Not(_) => true

  /**
   * Compiles `predicate` over dictionary-encoded UTF-8 columns into a code evaluator. Returns
   * `None` when any leaf needs another kind, an undecoded string column, or an unsupported form,
   * so the caller falls back to the general row evaluator.
   */
  def coded(
      predicate: TablePredicate,
      columns: Map[String, CodedUtf8],
  ): Option[CodedEval] = predicate match
    case TablePredicate.Compare(column, op, value) =>
      value match
        case Cell.Utf8(constant) =>
          columns.get(column).map { coded =>
            substringNeedle(constant) match
              case Some(needle) if op == TableCompareOp.Like || op == TableCompareOp.Unlike =>
                substringEval(coded, needle, op == TableCompareOp.Unlike)
              case _ =>
                val table = Array.tabulate(coded.dictionary.length) { code =>
                  if textMatches(op, coded.dictionary(code), constant) then True else False
                }
                val (codes, present, all) = (coded.codes, coded.present, coded.fullyPresent)
                new CodedEval:
                  def eval(row: Int): Byte =
                    if all || present(row) then table(codes(row)) else False
          }
        case _ => None
    case TablePredicate.IsNull(column) =>
      columns.get(column).map { coded =>
        val (present, all) = (coded.present, coded.fullyPresent)
        new CodedEval:
          def eval(row: Int): Byte = if all || present(row) then False else True
      }
    case TablePredicate.IsNotNull(column) =>
      columns.get(column).map { coded =>
        val (present, all) = (coded.present, coded.fullyPresent)
        new CodedEval:
          def eval(row: Int): Byte = if all || present(row) then True else False
      }
    case TablePredicate.And(left, right) =>
      for
        leftEval <- coded(left, columns)
        rightEval <- coded(right, columns)
      yield new CodedEval:
        def eval(row: Int): Byte =
          val leftValue = leftEval.eval(row)
          val rightValue = rightEval.eval(row)
          if leftValue == False || rightValue == False then False
          else if leftValue == True && rightValue == True then True
          else Unknown
    case TablePredicate.Or(left, right) =>
      for
        leftEval <- coded(left, columns)
        rightEval <- coded(right, columns)
      yield new CodedEval:
        def eval(row: Int): Byte =
          val leftValue = leftEval.eval(row)
          val rightValue = rightEval.eval(row)
          if leftValue == True || rightValue == True then True
          else if leftValue == False && rightValue == False then False
          else Unknown
    case TablePredicate.Not(input) =>
      coded(input, columns).map { inner =>
        new CodedEval:
          def eval(row: Int): Byte = inner.eval(row) match
            case False => True
            case True => False
            case _ => Unknown
      }

  /** The literal inside `%...%` when that middle contains no other `%` or `_`. */
  private def substringNeedle(pattern: String): Option[String] =
    val last = pattern.length - 1
    if pattern.length >= 2 && pattern.charAt(0) == '%' && pattern.charAt(last) == '%' then
      val middle = pattern.substring(1, last)
      if middle.indexOf('%') < 0 && middle.indexOf('_') < 0 then Some(middle) else None
    else None

  /**
   * One boolean per dictionary code. A null row is not a match: `NULL LIKE p` stays unknown and a
   * filter drops it. `NOT LIKE` flips the bit.
   */
  private def substringEval(coded: CodedUtf8, needle: String, unlike: Boolean): CodedEval =
    val hits = Array.tabulate(coded.dictionary.length) { code =>
      coded.dictionary(code).contains(needle)
    }
    val (codes, present, all) = (coded.codes, coded.present, coded.fullyPresent)
    new CodedEval:
      def eval(row: Int): Byte =
        if !all && !present(row) then False
        else if hits(codes(row)) != unlike then True
        else False

  private def textMatches(op: TableCompareOp, value: String, constant: String): Boolean =
    substringNeedle(constant) match
      case Some(needle) if op == TableCompareOp.Like => value.contains(needle)
      case Some(needle) if op == TableCompareOp.Unlike => !value.contains(needle)
      case _ => ParquetScalarCompare.textCompare(op, value, constant).getOrElse(false)
