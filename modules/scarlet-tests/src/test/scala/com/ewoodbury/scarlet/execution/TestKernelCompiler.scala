package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.ColumnKind

/** The kernel table names the wide kernels and declines the rest. */
class TestKernelCompiler extends AnyFlatSpec with Matchers:

  "an int filter" should "select the wide filter" in {
    KernelCompiler.compile(ColumnKind.Int32, ColumnOperator.Filter) shouldBe
      CompiledKernel.WideFilter
  }

  "a string sort" should "select the wide sort" in {
    KernelCompiler.compile(ColumnKind.Utf8, ColumnOperator.Sort) shouldBe CompiledKernel.WideSort
  }

  "a float32 sort" should "decline by name" in {
    KernelCompiler.compile(ColumnKind.Float32, ColumnOperator.Sort) shouldBe
      CompiledKernel.Declined("sort column is Float32")
  }

  "a decimal filter" should "decline by name" in {
    val compiled =
      KernelCompiler.compile(ColumnKind.Decimal(4, 2), ColumnOperator.Filter)
    compiled match
      case CompiledKernel.Declined(reason) =>
        reason.startsWith("filter column is Decimal") shouldBe true
      case CompiledKernel.WideFilter | CompiledKernel.WideSort =>
        fail("a decimal filter was selected")
  }
