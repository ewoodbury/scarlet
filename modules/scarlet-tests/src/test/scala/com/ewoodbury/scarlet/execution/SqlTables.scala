package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/** Column tables that more than one suite builds inline. The values are those tables. */
object SqlTables:

  def ints(column: String, values: Array[Int], parts: Int = 1): DistCollection[WideRow] =
    DistCollection.ofColumns(Vector(WideInput.ints(column, values)), parts)

  def nullableId: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.nullableInts("id", Array(1, 0), Array(true, false))),
      1,
    )

  def numsKq: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 3)),
        WideInput.nullableInts("q", Array(10, 0, 4), Array(true, false, true)),
      ),
      1,
    )

  def priced: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4)),
        WideInput.strings("k", Array("a", "a", "b", "a")),
        WideInput.decimals("price", 4, 2, Array(100L, 50L, 100L, 100L)),
      ),
      1,
    )

  def nullablePrice: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.nullableDecimals(
          "price",
          15,
          2,
          Array(150L, 0L, 250L),
          Array(true, false, true),
        ),
      ),
      2,
    )

  def textPair: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 3, 4, 5)),
        WideInput.nullableStrings(
          "a",
          Array("hi", "hi", "", "", ""),
          Array(true, true, false, true, false),
        ),
        WideInput.nullableStrings(
          "b",
          Array("there", "", "there", "x", ""),
          Array(true, false, true, true, false),
        ),
      ),
      2,
    )

  def region: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("regionkey", Array(1, 2)),
        WideInput.strings("name", Array("EU", "AS")),
      ),
      1,
    )

  def q6(inside: Int, edge: Int): DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("l_shipdate", Array(inside, inside, inside, edge)),
        WideInput.decimals("l_discount", 12, 2, Array(6L, 5L, 7L, 6L)),
        WideInput.decimals("l_quantity", 15, 2, Array(1000L, 2000L, 2400L, 1000L)),
        WideInput.decimals("l_extendedprice", 15, 2, Array(10000L, 5000L, 1000L, 1000L)),
      ),
      2,
    )
