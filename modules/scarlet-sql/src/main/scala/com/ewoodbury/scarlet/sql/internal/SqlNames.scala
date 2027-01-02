package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.Alias
import net.sf.jsqlparser.schema.{Column, Table}

/**
 * A table, column, or alias name with one pair of double quotes or backticks removed.
 *
 * An unquoted name is the same string, so a statement without quotes does no extra work. Text in
 * single quotes is a string, not a name, and never reaches this.
 */
private[sql] object SqlNames:

  def column(column: Column): String = bare(column.getColumnName)

  def table(table: Table): String = bare(table.getName)

  def alias(alias: Alias): String = bare(alias.getName)

  /** Null stays null. A name that does not start and end with a quote is returned as it is. */
  def bare(name: String): String =
    if name == null || name.length < 2 then name
    else
      val mark = name.charAt(0)
      if (mark == '"' || mark == '`') && name.charAt(name.length - 1) == mark then
        val inner = name.substring(1, name.length - 1)
        if inner.indexOf(mark) < 0 then inner else inner.replace(s"$mark$mark", mark.toString)
      else name
