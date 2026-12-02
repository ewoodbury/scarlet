package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.ColumnKind

/** One wide operator the compiler can name. */
enum ColumnOperator:
  case Filter, Sort

/**
 * The existing kernel a `(ColumnKind, operator)` pair selects, or a named decline.
 *
 * Int, long, double, and string filter and sort select the wide kernels that already run. Every
 * other pair declines by name. This table does not change which kernel a plan runs.
 */
enum CompiledKernel:
  case WideFilter
  case WideSort
  case Declined(reason: String)

object KernelCompiler:

  def compile(kind: ColumnKind, operator: ColumnOperator): CompiledKernel = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Utf8 =>
      operator match
        case ColumnOperator.Filter => CompiledKernel.WideFilter
        case ColumnOperator.Sort => CompiledKernel.WideSort
    case other =>
      CompiledKernel.Declined(s"${nameOf(operator)} column is $other")

  private def nameOf(operator: ColumnOperator): String = operator match
    case ColumnOperator.Filter => "filter"
    case ColumnOperator.Sort => "sort"
