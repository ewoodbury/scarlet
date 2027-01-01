package com.ewoodbury.scarlet.api.internal

import com.ewoodbury.scarlet.api.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Wide-column builders: grouped aggregates and limits over `Row` datasets. Re-exported from
 * [[DatasetPlans]] so call sites keep importing `DatasetPlans.*`.
 */
private[scarlet] object DatasetColumnBuilders:

  extension [A](dataset: Dataset[A])
    /**
     * Groups by one int, long, or string column. A numeric measure emits count, sum, min, and max.
     * A string measure emits count, min, and max, and has no sum. A null key is dropped. A null
     * measure is counted and skipped by the other aggregates. One pass. This does not build value
     * lists.
     */
    def groupColumns(key: Int, measure: Int)(using ev: A =:= Row): Dataset[Row] =
      DatasetPlans(
        GroupPlan.one(DatasetErasure.widePlan(DatasetPlans.plan(dataset)), key, measure),
      )

    /**
     * Groups by each key and emits count, then one column per measure, in list order. A shape the
     * existing kernels already run stays on those kernels. A null key is dropped. First-seen key
     * order is the order of a shape those kernels do not run.
     */
    def groupColumns(keys: Vector[Int], measures: Vector[Measure])(using
        ev: A =:= Row,
    ): Dataset[Row] =
      DatasetPlans(
        GroupPlan.listed(DatasetErasure.widePlan(DatasetPlans.plan(dataset)), keys, measures),
      )

    /**
     * Groups by two columns, each an int, a long, or a string. A numeric measure emits count, sum,
     * min, and max. A string measure emits count, min, and max, and has no sum. A null in either
     * key is dropped. A null measure is counted and skipped by the other aggregates. This does not
     * call `groupByKey`.
     */
    def groupColumns(key: Int, key2: Int, measure: Int)(using
        ev: A =:= Row,
    ): Dataset[Row] =
      DatasetPlans(
        GroupPlan.two(DatasetErasure.widePlan(DatasetPlans.plan(dataset)), key, key2, measure),
      )

    /**
     * Exact distinct count of one int, long, or string column. Nulls are skipped. An empty string
     * counts. Empty input, and a column of only nulls, return zero. This does not spill.
     */
    def countDistinctColumn(ordinal: Int)(using ev: A =:= Row): Long =
      WideFields.known(DatasetErasure.widePlan(DatasetPlans.plan(dataset))).foreach { fields =>
        val field = fields.lift(ordinal).getOrElse {
          throw new IllegalArgumentException(s"column $ordinal outside width ${fields.size}")
        }
        field.kind match
          case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 |
              ColumnKind.Utf8 | ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time |
              ColumnKind.Binary | ColumnKind.Uuid =>
            ()
          case other => throw new IllegalArgumentException(s"distinct of $other is not supported")
      }
      DatasetService.get.countWideDistinct(
        DatasetErasure.widePlan(DatasetPlans.plan(dataset)),
        ordinal,
      )

    /**
     * Groups by one int, long, or string column and appends an exact distinct count of one int,
     * long, or string column. The four aggregates stay. The distinct column may differ from the
     * measure. A null key is dropped. A null distinct value is skipped. An empty string counts.
     */
    def groupDistinct(key: Int, measure: Int, distinct: Int)(using
        ev: A =:= Row,
    ): Dataset[Row] =
      DatasetPlans(
        GroupPlan.distinct(
          DatasetErasure.widePlan(DatasetPlans.plan(dataset)),
          key,
          None,
          measure,
          distinct,
        ),
      )

    /**
     * Groups by two columns and appends one exact distinct count. The measure and the null rules
     * match [[groupDistinct]].
     */
    def groupDistinct(key: Int, key2: Int, measure: Int, distinct: Int)(using
        ev: A =:= Row,
    ): Dataset[Row] =
      DatasetPlans(
        GroupPlan.distinct(
          DatasetErasure.widePlan(DatasetPlans.plan(dataset)),
          key,
          Some(key2),
          measure,
          distinct,
        ),
      )

    /** Appends the min of one other string. Count, min, and max stay. A null string is skipped. */
    def groupStringMin(key: Int, measure: Int, textMin: Int)(using
        ev: A =:= Row,
    ): Dataset[Row] =
      DatasetPlans(
        GroupPlan.stringMin(
          DatasetErasure.widePlan(DatasetPlans.plan(dataset)),
          key,
          measure,
          textMin,
          None,
        ),
      )

    /** [[groupStringMin]] with an exact distinct count appended after the second min. */
    def groupStringMin(key: Int, measure: Int, textMin: Int, distinct: Int)(using
        ev: A =:= Row,
    ): Dataset[Row] =
      DatasetPlans(
        GroupPlan.stringMin(
          DatasetErasure.widePlan(DatasetPlans.plan(dataset)),
          key,
          measure,
          textMin,
          Some(distinct),
        ),
      )

    /** Appends the sum of one other int or long. An average is that sum divided by the count. */
    def groupSum(key: Int, measure: Int, sum2: Int, distinct: Int)(using
        ev: A =:= Row,
    ): Dataset[Row] =
      DatasetPlans(
        GroupPlan.sum(
          DatasetErasure.widePlan(DatasetPlans.plan(dataset)),
          key,
          measure,
          sum2,
          distinct,
        ),
      )

    /**
     * Keeps the first `count` rows in the child order. A negative count is refused. This is not
     * [[take]].
     */
    def limitColumns(count: Int)(using ev: A =:= Row): Dataset[Row] =
      dataset.limitColumns(count, 0)

    /** Drops `skip` rows, then keeps `count`. A negative count or skip is refused. */
    def limitColumns(count: Int, skip: Int)(using ev: A =:= Row): Dataset[Row] =
      require(count >= 0, "limit must not be negative")
      require(skip >= 0, "offset must not be negative")
      DatasetPlans(
        WideRel.map(DatasetErasure.widePlan(DatasetPlans.plan(dataset)))(rel =>
          Rel.Limit(rel, count, skip),
        ),
      )
