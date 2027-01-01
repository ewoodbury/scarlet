package com.ewoodbury.scarlet.core.internal

import java.util.Locale

/** The texts that a cast reads as a boolean, in any case, as DuckDB does. */
private[scarlet] object BoolText:

  def parse(text: String): Option[Boolean] = text.toLowerCase(Locale.ROOT) match
    case "true" | "t" | "1" | "yes" | "y" => Some(true)
    case "false" | "f" | "0" | "no" | "n" => Some(false)
    case _ => None
