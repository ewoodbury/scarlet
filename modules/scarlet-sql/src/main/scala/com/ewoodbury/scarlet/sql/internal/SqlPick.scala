package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import com.ewoodbury.scarlet.core.internal.PickKind

/** Names for `any_value`, `first`, and `last`. */
private[sql] object SqlPick:

  def name(name: String): Option[String] =
    val lower = name.toLowerCase(Locale.ROOT)
    lower match
      case "any_value" | "first" | "last" => Some(lower)
      case _ => None

  def kind(name: String): Option[PickKind] =
    name.toLowerCase(Locale.ROOT) match
      case "any_value" => Some(PickKind.AnyValue)
      case "first" => Some(PickKind.First)
      case "last" => Some(PickKind.Last)
      case _ => None

  def label(kind: PickKind): String = kind match
    case PickKind.AnyValue => "any_value"
    case PickKind.First => "first"
    case PickKind.Last => "last"
