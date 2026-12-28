package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.TableSource

/**
 * A [[TableSource]] that returns only rows its predicate accepts, so the engine need not test them
 * again.
 *
 * The promise covers a comparison of an `Int32`, `Int64`, `Date`, `Timestamp`, `Decimal`, or
 * `Utf8` column with a literal of its kind, a null test on any column, and `And` and `Or` of
 * those. A null never passes a comparison. It does not hold while the query sets `maxInputRows`,
 * because such a scan returns every row.
 */
private[scarlet] trait ExactPredicateSource extends TableSource
