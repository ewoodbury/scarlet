package com.ewoodbury.scarlet.javaapi.internal

import java.lang.reflect.{Constructor, RecordComponent}

import com.ewoodbury.scarlet.api.internal.{ColumnCodec, RecordValues}
import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.ScarletFailure
import com.ewoodbury.scarlet.javaapi.Table

/** Java record bridge. Reflection stays in this module; [[Table]] and SQL only forward. */
private[javaapi] object Records:

  private[javaapi] def fromRecords[R](recordClass: Class[R], rows: java.lang.Iterable[R]): Table =
    val components = componentsOf(recordClass)
    val names = componentNames(components)
    val codecs = componentCodecs(components)
    val (fields, dataset) =
      ColumnCodec.dataset(names, codecs, extracted(recordClass, components, rows))
    new Table(dataset, fields)

  private[javaapi] def read[R](
      recordClass: Class[R],
      fields: Vector[ColumnField],
      rows: Iterable[com.ewoodbury.scarlet.core.Row],
  ): java.util.List[R] =
    val components = componentsOf(recordClass)
    val names = componentNames(components)
    val codecs = componentCodecs(components)
    val indexes = ColumnCodec.align(names, codecs, fields)
    val bindings = ColumnCodec.bindings(names, codecs, indexes)
    val ctor = constructorOf(recordClass, components)
    val out = new java.util.ArrayList[R]()
    val iterator = rows.iterator
    while iterator.hasNext do
      val arguments = ColumnCodec.arguments(bindings, iterator.next().cells)
      val _ = out.add(recordClass.cast(construct(ctor, arguments)))
    out

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def componentsOf[R](recordClass: Class[R]): Array[RecordComponent] =
    if recordClass == null then throw ScarletFailure.user("a record class is required")
    val components = recordClass.getRecordComponents
    if components == null then RecordValues.notRecord(recordClass.getName)
    else if components.length == 0 then RecordValues.needsField("a record")
    else components

  private def componentNames(components: Array[RecordComponent]): Vector[String] =
    Vector.tabulate(components.length)(index => components(index).getName)

  private def componentCodecs(components: Array[RecordComponent]): Vector[ColumnCodec] =
    Vector.tabulate(components.length)(index => codecFor(components(index).getType))

  private def codecFor(fieldType: Class[?]): ColumnCodec =
    if fieldType == classOf[Int] then ColumnCodec.int32(false)
    else if fieldType == classOf[java.lang.Integer] then ColumnCodec.int32(true)
    else if fieldType == classOf[Long] then ColumnCodec.int64(false)
    else if fieldType == classOf[java.lang.Long] then ColumnCodec.int64(true)
    else if fieldType == classOf[Float] then ColumnCodec.float32(false)
    else if fieldType == classOf[java.lang.Float] then ColumnCodec.float32(true)
    else if fieldType == classOf[Double] then ColumnCodec.float64(false)
    else if fieldType == classOf[java.lang.Double] then ColumnCodec.float64(true)
    else if fieldType == classOf[Boolean] then ColumnCodec.bool(false)
    else if fieldType == classOf[java.lang.Boolean] then ColumnCodec.bool(true)
    else if fieldType == classOf[String] then ColumnCodec.utf8(true)
    else if fieldType == classOf[java.math.BigDecimal] then ColumnCodec.decimal(true)
    else if fieldType == classOf[java.time.LocalDate] then ColumnCodec.date(true)
    else if fieldType == classOf[java.time.LocalDateTime] then ColumnCodec.localDateTime(true)
    else if fieldType == classOf[java.time.Instant] then ColumnCodec.instant(true)
    else if fieldType == classOf[java.time.LocalTime] then ColumnCodec.time(true)
    else if fieldType == classOf[java.util.UUID] then ColumnCodec.uuid(true)
    else if fieldType == classOf[Array[Byte]] then ColumnCodec.binary(true)
    else ColumnCodec.unsupported(fieldType.getTypeName)

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def extracted[R](
      recordClass: Class[R],
      components: Array[RecordComponent],
      rows: java.lang.Iterable[R],
  ): Vector[Vector[Object]] =
    if rows == null then throw ScarletFailure.user("records are required")
    val accessors = components.map(_.getAccessor)
    def walk(
        iterator: java.util.Iterator[R],
        acc: List[Vector[Object]],
    ): List[Vector[Object]] =
      if !iterator.hasNext then acc.reverse
      else
        val row = iterator.next()
        if row == null then throw ScarletFailure.user(s"${recordClass.getName} row is null")
        if !recordClass.isInstance(row) then
          throw ScarletFailure.user(s"${recordClass.getName} row is a ${row.getClass.getName}")
        val values = Vector.tabulate(accessors.length) { index =>
          accessible(accessors(index).getName, accessors(index).invoke(row))
        }
        walk(iterator, values :: acc)
    walk(rows.iterator, Nil).toVector

  private def constructorOf[R](
      recordClass: Class[R],
      components: Array[RecordComponent],
  ): Constructor[R] =
    recordClass.getDeclaredConstructor(components.map(_.getType)*)

  private def construct[R](ctor: Constructor[R], arguments: Array[Object]): R =
    accessible(ctor.getDeclaringClass.getName, ctor.newInstance(arguments*))

  private def accessible[A](member: String, body: => A): A =
    try body
    catch
      case denied: IllegalAccessException =>
        throw ScarletFailure.user(s"$member is not accessible", denied)
