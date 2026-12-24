package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EpochMinute

/**
 * Small samples for the published statements whose keys no longer fit in [[PublishedWalk]].
 *
 * ClickBench 38 and 41 use the ClickBenchSlice index rules: CounterID is 62 when `index % 8` is 1,
 * DontCountHits is 0 on an odd index, and IsRefresh is 0 unless `index % 4` is 0. Counts in these
 * samples do not tie, so ordering by the count fixes the row order.
 */
private[execution] object PublishedWalkFold:

  /** User, epoch seconds, phrase. Counts are 3, 2, and 1. */
  private val minuteRows: Vector[(Long, Long, String)] = Vector(
    (5L, 60L, "a"),
    (5L, 61L, "a"),
    (5L, 119L, "a"),
    (7L, 0L, "b"),
    (7L, 1L, "b"),
    (5L, 0L, "a"),
  )

  /** Title, date text, and the generator index. */
  private val titleRows: Vector[(String, String, Int)] = Vector(
    ("a", "2013-07-01", 1),
    ("a", "2013-07-01", 9),
    ("b", "2013-07-01", 17),
    ("c", "2013-07-01", 3),
    ("a", "2013-06-01", 1),
  )

  /** Width, height, date text, and the generator index. */
  private val windowRows: Vector[(Int, Int, String, Int)] = Vector(
    (1, 3, "2013-07-01", 1),
    (1, 3, "2013-07-01", 9),
    (2, 4, "2013-07-01", 17),
    (9, 9, "2013-07-01", 3),
    (2, 4, "2013-06-01", 1),
  )

  def minuteTables(): Map[String, Dataset[Row]] =
    PublishedWalk.one(
      "hits",
      PublishedWalk.longs("UserID", minuteRows.map(_._1)*),
      PublishedWalk.longs("EventTime", minuteRows.map(_._2)*),
      PublishedWalk.strings("SearchPhrase", minuteRows.map(_._3)*),
    )

  def minuteFold(): Vector[Vector[Cell]] =
    minuteRows
      .groupBy { case (user, time, phrase) => (user, EpochMinute.minute(time), phrase) }
      .toVector
      .map { case ((user, minute, phrase), rows) => (rows.length.toLong, user, minute, phrase) }
      .sortBy { case (count, _, _, _) => -count }
      .take(10)
      .map { case (count, user, minute, phrase) =>
        PublishedWalk.line(
          Cell.Int64(user),
          Cell.Int32(minute),
          Cell.Utf8(phrase),
          Cell.Int64(count),
        )
      }

  def titleTables(): Map[String, Dataset[Row]] =
    val dates = titleRows.map { case (_, text, _) => PublishedWalk.day(text) }
    val indexes = titleRows.map(_._3)
    PublishedWalk.one(
      "hits",
      PublishedWalk.strings("Title", titleRows.map(_._1)*),
      PublishedWalk.ints("EventDate", dates*),
      PublishedWalk.ints("CounterID", indexes.map(counterOf)*),
      PublishedWalk.ints("DontCountHits", indexes.map(dontCountOf)*),
      PublishedWalk.ints("IsRefresh", indexes.map(refreshOf)*),
    )

  def titleFold(): Vector[Vector[Cell]] =
    countedDrop(titleRows.collect {
      case (title, text, index) if flagsPass(index) && inJuly(text) => title
    })(title => PublishedWalk.line(Cell.Utf8(title)))

  def windowTables(): Map[String, Dataset[Row]] =
    val dates = windowRows.map { case (_, _, text, _) => PublishedWalk.day(text) }
    val indexes = windowRows.map(_._4)
    PublishedWalk.one(
      "hits",
      PublishedWalk.ints("WindowClientWidth", windowRows.map(_._1)*),
      PublishedWalk.ints("WindowClientHeight", windowRows.map(_._2)*),
      PublishedWalk.ints("EventDate", dates*),
      PublishedWalk.ints("CounterID", indexes.map(counterOf)*),
      PublishedWalk.ints("DontCountHits", indexes.map(dontCountOf)*),
      PublishedWalk.ints("IsRefresh", indexes.map(refreshOf)*),
    )

  def windowFold(): Vector[Vector[Cell]] =
    countedDrop(windowRows.collect {
      case (width, height, text, index) if flagsPass(index) && inJuly(text) => (width, height)
    }) { case (width, height) =>
      PublishedWalk.line(Cell.Int32(width), Cell.Int32(height))
    }

  /** 62 when `index % 8` is 1, otherwise `index % 8`. */
  private def counterOf(index: Int): Int =
    if index % 8 == 1 then 62 else index % 8

  /** 0 on an odd index. Even indexes are 1. */
  private def dontCountOf(index: Int): Int =
    if index % 2 == 1 then 0 else 1

  /** 0 unless `index % 4` is 0. */
  private def refreshOf(index: Int): Int =
    if index % 4 == 0 then 1 else 0

  private def flagsPass(index: Int): Boolean =
    counterOf(index) == 62 && dontCountOf(index) == 0 && refreshOf(index) == 0

  private def inJuly(text: String): Boolean =
    val date = PublishedWalk.day(text)
    date >= PublishedWalk.day("2013-07-01") && date <= PublishedWalk.day("2013-07-31")

  private def countedDrop[K](kept: Vector[K])(cells: K => Vector[Cell]): Vector[Vector[Cell]] =
    kept
      .groupBy(identity)
      .toVector
      .map { case (key, rows) => (rows.length.toLong, key) }
      .sortBy { case (count, _) => -count }
      .slice(1, 11)
      .map { case (count, key) => cells(key) :+ Cell.Int64(count) }
