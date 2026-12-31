package com.ewoodbury.scarlet.execution

import java.time.{LocalDate, LocalDateTime}

import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/**
 * Fixture helpers shared by the DuckDB differential suites: building a `WideInput` column from
 * `Cell`s, and parsing a date or timestamp literal. Consolidated from the per-suite copies so a
 * new suite does not repeat them; every query and expected result is unchanged.
 */
object DifferentialFixtures:

  def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt

  def micros(text: String): Long =
    LocalDateTime.parse(text).toInstant(java.time.ZoneOffset.UTC).toEpochMilli * 1000L
