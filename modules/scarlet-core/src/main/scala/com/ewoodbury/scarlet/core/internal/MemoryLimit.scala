package com.ewoodbury.scarlet.core.internal

/** The size of the memory pool that all queries of this process share. */
private[scarlet] object MemoryLimit:

  /** The one public setting: a share of the heap such as `50%`, or a size such as `512m`. */
  val Property = "scarlet.memory.limit"

  /** What [[Property]] says now, or half the heap. */
  def configured: Long =
    val heap = Runtime.getRuntime.maxMemory
    Option(System.getProperty(Property)).fold(heap / 2L)(limitOf(_, heap))

  /** The bytes that `text` asks for, of a heap of `heap` bytes. */
  def limitOf(text: String, heap: Long): Long =
    val Share = """(\d{1,3})\s*%""".r
    val Size = """(\d{1,18})\s*([kKmMgG]?)[bB]?""".r
    val bytes = text.trim match
      case Share(percent) => BigInt(heap) * BigInt(percent) / 100
      case Size(count, unit) =>
        val shift = unit.toLowerCase(java.util.Locale.ROOT) match
          case "k" => 10
          case "m" => 20
          case "g" => 30
          case _ => 0
        BigInt(count) << shift
      case _ => BigInt(0)
    if bytes <= 0 || bytes > heap then
      throw new IllegalArgumentException(
        s"$Property must be a share of the heap such as 50% or a size such as 512m, more than " +
          s"zero and at most the heap of $heap bytes, got '$text'",
      )
    bytes.toLong
