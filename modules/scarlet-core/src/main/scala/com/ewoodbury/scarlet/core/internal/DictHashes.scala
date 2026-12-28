package com.ewoodbury.scarlet.core.internal

/**
 * `String.hashCode` of every entry of one dictionary, in dictionary order, made on first use. A
 * null entry hashes to `0`.
 *
 * Columns that share a dictionary share this too. A string's cached hash is in the string object,
 * so a pass that reads it for a million strings in code order misses the cache for nearly each
 * one. An `int` array does not.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[scarlet] final class DictHashes(dictionary: Array[String]):
  @volatile private var made: Array[Int] = null

  def known: Boolean = made ne null

  def values: Array[Int] =
    val found = made
    if found ne null then found
    else
      synchronized {
        if made eq null then
          val out = new Array[Int](dictionary.length)
          var code = 0
          while code < out.length do
            val text = dictionary(code)
            if text ne null then out(code) = text.hashCode
            code += 1
          made = out
        made
      }

private[scarlet] object DictHashes:
  /** Hashes that were already at hand. Retains `hashes`. */
  def of(dictionary: Array[String], hashes: Array[Int]): DictHashes =
    require(
      hashes.length == dictionary.length,
      s"${hashes.length} hashes for ${dictionary.length} strings",
    )
    val out = new DictHashes(dictionary)
    out.made = hashes
    out
