package com.ewoodbury.scarlet.api

import com.ewoodbury.scarlet.core.WideInput

/**
 * Scala-visible delegate for the package-private Java [[ColumnBridge]], so the internal column
 * holders in `api.internal` can build columns and read inputs without a public bridge.
 */
private[scarlet] object ColumnAccess:
  def make(input: WideInput): Column = ColumnBridge.make(input)

  def input(column: Column): WideInput = ColumnBridge.input(column)
