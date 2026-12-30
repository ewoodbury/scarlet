package com.ewoodbury.scarlet.columnar.internal


import HashAggregate.Int32Aggs

/**
 * Row scans for [[HashAggregate]]: the dense and sparse loops that feed one `GroupTable` from
 * `(key, value)` columns, for sums and for min/max measures. Each scan takes the table and the
 * columns and leaves the table holding the groups seen; `HashAggregate` compacts it after.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object HashAggregateScans:

  private[scarlet] def scanSumLongDense(
      table: HashAggregateGroupTable.GroupTable,
      keys: Int32Column,
      values: Int64Column,
      remember: Boolean = false,
  ): Unit =
    table.addPresentSums(keys.values, values.values, keys.length, remember)

  private[scarlet] def scanSumLongSparse(
      table: HashAggregateGroupTable.GroupTable,
      keys: Int32Column,
      values: Int64Column,
  ): Unit =
    val keyValues = keys.values
    val keyWords = keys.validity.words
    val valueValues = values.values
    val valueWords = values.validity.words
    val rows = keys.length
    var row = 0
    while (row < rows) {
      if (Validity.isSet(keyWords, row)) then
        val slot = table.ensure(keyValues(row))
        if (Validity.isSet(valueWords, row)) then table.accumulate(slot, valueValues(row))
      row += 1
    }

  private[scarlet] def scanMeasureDense(
      table: HashAggregateGroupTable.GroupTable,
      keys: Int32Column,
      values: Int32Column,
  ): Unit =
    val keyValues = keys.values
    val valueValues = values.values
    val rows = keys.length
    var row = 0
    while (row < rows) {
      table.observe(table.ensure(keyValues(row)), valueValues(row))
      row += 1
    }

  private[scarlet] def scanMeasureDenseFiltered(
      table: HashAggregateGroupTable.GroupTable,
      keys: Int32Column,
      values: Int32Column,
      keep: ColumnKernel.Int32Predicate,
      map: ColumnKernel.Int32Map,
  ): Unit =
    val keyValues = keys.values
    val valueValues = values.values
    val rows = keys.length
    var row = 0
    while (row < rows) {
      val value = valueValues(row)
      if (keep(value)) then table.observe(table.ensure(keyValues(row)), map(value))
      row += 1
    }

  private[scarlet] def scanMeasureSparse(
      table: HashAggregateGroupTable.GroupTable,
      keys: Int32Column,
      values: Int32Column,
      filtered: Boolean,
      keep: ColumnKernel.Int32Predicate,
      map: ColumnKernel.Int32Map,
  ): Unit =
    val keyValues = keys.values
    val keyWords = keys.validity.words
    val valueValues = values.values
    val valueWords = values.validity.words
    val rows = keys.length
    var row = 0
    while (row < rows) {
      if (Validity.isSet(keyWords, row)) then
        val valuePresent = Validity.isSet(valueWords, row)
        if (filtered) then
          if (valuePresent) then
            val value = valueValues(row)
            if (keep(value)) then table.observe(table.ensure(keyValues(row)), map(value))
        else
          val slot = table.ensure(keyValues(row))
          if (valuePresent) then table.observe(slot, valueValues(row))
      row += 1
    }
