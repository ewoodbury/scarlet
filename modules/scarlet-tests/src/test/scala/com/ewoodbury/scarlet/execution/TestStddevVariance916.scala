package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

final class TestStddevVariance916 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "stddev and variance" should "be refused with the function named" in {
    refused("select stddev(k) from nums", "stddev is not supported", nums)
    refused("select stddev_samp(k) from nums", "stddev_samp is not supported", nums)
    refused("select stddev_pop(k) from nums", "stddev_pop is not supported", nums)
    refused("select variance(k) from nums", "variance is not supported", nums)
    refused("select var_samp(k) from nums", "var_samp is not supported", nums)
    refused("select var_pop(k) from nums", "var_pop is not supported", nums)
  }

  "stddev and variance" should "be refused with the function named over groups" in {
    refused("select stddev(k) from nums group by k", "stddev is not supported", nums)
    refused("select var_pop(k) from nums group by q", "var_pop is not supported", nums)
    refused(
      "select avg(k), stddev(k) from nums",
      "stddev is not supported",
      nums,
    )
  }

  "stddev and variance" should "be refused with the function named in a single-row group" in {
    refused("select var_samp(k) from nums where k = 1", "var_samp is not supported", nums)
    refused("select stddev_pop(q) from nums where k > 10000", "stddev_pop is not supported", nums)
  }
