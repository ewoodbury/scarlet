package com.ewoodbury.scarlet.execution

/** The estimate that a group reserves for its rows and its table. */
private[execution] object WideGroupSpill:

  def retainedBytes(rows: Int, width: Int): Long =
    if rows <= 0 then 0L
    else
      val columns = math.max(width, 0) + 1
      rows.toLong * (columns.toLong * 8L + 1L)
