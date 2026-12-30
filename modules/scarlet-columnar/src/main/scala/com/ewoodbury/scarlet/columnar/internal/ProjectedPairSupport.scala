package com.ewoodbury.scarlet.columnar.internal

/**
 * Slot helpers shared by the projected pair reduce/count kernels: the string-pair and long-pair
 * `slot` lookups (the predicate is the function the planner stored, not a second wrapper) and the
 * open-addressed `locate` probe. Consolidated from `ProjectedStringAboveReduce`,
 * `ProjectedStringPairCount`, `ProjectedLongAboveReduce`, and `ProjectedLongPairCount` (1014);
 * error messages are unchanged.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object ProjectedPairSupport:

  def stringSlot(step: Selection.Step): StringPairProject.Slot = step match
    case Selection.Step.Utf8(0, predicate) => StringPairProject.Slot.Key(predicate)
    case Selection.Step.Int32(1, predicate) => StringPairProject.Slot.Value(predicate)
    case Selection.Step.Utf8(column, _) =>
      throw new IllegalStateException(s"pair slot must be a key or a value, got $column")
    case Selection.Step.Int32(column, _) =>
      throw new IllegalStateException(s"pair slot must be a key or a value, got $column")
    case Selection.Step.Int64(_, _) | Selection.Step.Float64(_, _) | Selection.Step.Bool(_, _) |
        Selection.Step.IntPair(_) | Selection.Step.LongPair(_) | Selection.Step.StringPair(_) |
        Selection.Step.IntTriple(_, _) =>
      throw new IllegalStateException(
        "slot above a string pair project is a string key or an int value",
      )

  def longSlot(step: Selection.Step): (Int, Long => Boolean) = step match
    case Selection.Step.Int64(column, predicate) if column == 0 || column == 1 =>
      (column, value => predicate(value))
    case Selection.Step.Int64(column, _) =>
      throw new IllegalStateException(s"pair slot must be a key or a value, got $column")
    case Selection.Step.Int32(_, _) | Selection.Step.Float64(_, _) | Selection.Step.Bool(_, _) |
        Selection.Step.Utf8(_, _) | Selection.Step.IntPair(_) | Selection.Step.LongPair(_) |
        Selection.Step.StringPair(_) | Selection.Step.IntTriple(_, _) =>
      throw new IllegalStateException("slot above a long pair project is a long key or value")

  /** Probe with the mixed `hashCode`. Distinct strings that share a hash stay distinct. */
  def locate(keys: Array[String], mask: Int, key: String): Int =
    var slot = ColumnHash.mix(key.hashCode) & mask
    var current = keys(slot)
    while (!BatchCodec.isAbsent(current) && !current.equals(key)) {
      slot = (slot + 1) & mask
      current = keys(slot)
    }
    slot

end ProjectedPairSupport
