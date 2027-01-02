package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment W1624a, from `cast/test_bit_cast.test` records 7, 8, 15, and 16. `'00001111'::BIT` is
 * the bits of 15. `INTEGER` and `BIGINT` read that number. `FLOAT` and `DOUBLE` reinterpret those
 * bits, zero-padded on the left. A varchar of the same digits stays a decimal. A bit string longer
 * than the target is refused by name.
 */
final class TestBitNumberCastW1624a extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val one: Map[String, Dataset[Row]] =
    Map("t" -> DatasetPlans.ofColumns(Vector(WideInput.ints("k", Array(1)))))

  "cast/test_bit_cast.test" should "read '00001111'::BIT as 15, not 1111" in {
    val _ = duckPaths("select '00001111'::BIT::INTEGER as n from t", one)
    val _ = duckPaths("select '00001111'::BIT::BIGINT as n from t", one)
    val _ = duckPaths("select cast('00001111' as bit)::integer as n from t", one)
  }

  it should "reinterpret those bits as FLOAT and DOUBLE" in {
    val _ = duckPaths("select '00001111'::BIT::FLOAT as n from t", one)
    val _ = duckPaths("select '00001111'::BIT::DOUBLE as n from t", one)
  }

  it should "keep a varchar of the same digits as a decimal integer" in {
    val _ = duckPaths("select '00001111'::INTEGER as n from t", one)
  }

  it should "refuse a bit string that does not fit INTEGER" in {
    refused(
      "select '100001111000011110000111100001111'::BIT::INTEGER as n from t",
      "does not fit INTEGER",
      one,
    )
  }
