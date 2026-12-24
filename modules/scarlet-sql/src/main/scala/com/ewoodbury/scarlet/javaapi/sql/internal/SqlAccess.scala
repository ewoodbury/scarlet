package com.ewoodbury.scarlet.javaapi.sql.internal

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.internal.ScarletFailure
import com.ewoodbury.scarlet.core.{BinaryBytes, Row}
import com.ewoodbury.scarlet.javaapi.Table
import com.ewoodbury.scarlet.javaapi.internal.TableHandles
import com.ewoodbury.scarlet.sql.SqlParam

/** Internal bridges and parameter decoding for Java SQL callers. */
private[javaapi] object SqlAccess:

  private[javaapi] def tables(tables: java.util.Map[String, Table]): Map[String, Dataset[Row]] =
    def convert(
        iterator: java.util.Iterator[java.util.Map.Entry[String, Table]],
        acc: Map[String, Dataset[Row]],
    ): Map[String, Dataset[Row]] =
      if !iterator.hasNext then acc
      else
        val entry = iterator.next()
        convert(iterator, acc + (entry.getKey -> TableHandles.collection(entry.getValue)))
    convert(tables.entrySet().iterator(), Map.empty)

  // The wildcard list is a reference list. Naming that erasure keeps the decoder off `Any`.
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"))
  private[javaapi] def params(params: java.util.List[?]): Seq[SqlParam] =
    if params == null then throw ScarletFailure.user("sql parameters must not be null")
    val iterator = params.asInstanceOf[java.util.List[Object]].iterator()
    def read(acc: Vector[SqlParam]): Vector[SqlParam] =
      if !iterator.hasNext then acc
      else read(acc :+ decode(iterator.next()))
    read(Vector.empty)

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def decode(value: Object): SqlParam = value match
    case null => SqlParam.Null
    case number: java.lang.Integer => SqlParam.Int(number.longValue)
    case number: java.lang.Long => SqlParam.Int(number.longValue)
    case number: java.lang.Short => SqlParam.Int(number.longValue)
    case number: java.lang.Byte => SqlParam.Int(number.longValue)
    case number: java.lang.Double => SqlParam.Fractional(number.doubleValue)
    case number: java.lang.Float => SqlParam.Fractional(number.doubleValue)
    case flag: java.lang.Boolean => SqlParam.Bool(flag.booleanValue)
    case text: String => SqlParam.Text(text)
    case bytes: Array[Byte] => SqlParam.Bytes(BinaryBytes(bytes))
    case id: java.util.UUID =>
      SqlParam.Uuid(id.getMostSignificantBits, id.getLeastSignificantBits)
    case day: java.time.LocalDate =>
      val epoch = day.toEpochDay
      if epoch < Int.MinValue || epoch > Int.MaxValue then
        throw ScarletFailure.user(s"$epoch is not a date")
      else SqlParam.Date(epoch.toInt)
    case clock: java.time.LocalTime => SqlParam.Time(clock.toNanoOfDay / 1000L)
    case stamp: java.time.LocalDateTime =>
      SqlParam.Timestamp(microsOf(stamp.toEpochSecond(java.time.ZoneOffset.UTC), stamp.getNano))
    case instant: java.time.Instant =>
      SqlParam.Timestamp(microsOf(instant.getEpochSecond, instant.getNano))
    case number: java.math.BigDecimal =>
      if number.scale != 0 then throw ScarletFailure.user("a decimal parameter must be an integer")
      else
        try SqlParam.Int(number.longValueExact)
        catch
          case _: ArithmeticException =>
            throw ScarletFailure.user("a decimal parameter does not fit a long")
    case other =>
      throw ScarletFailure.user(s"parameter ${other.getClass.getName} is not supported")

  private def microsOf(seconds: Long, nanos: Int): Long =
    try Math.addExact(Math.multiplyExact(seconds, 1000000L), nanos / 1000L)
    catch
      case _: ArithmeticException =>
        throw ScarletFailure.user("a timestamp parameter does not fit")
