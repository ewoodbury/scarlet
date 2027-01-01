package com.ewoodbury.scarlet.api.internal

import scala.compiletime.{constValueTuple, erasedValue, summonFrom}
import scala.deriving.Mirror
import scala.reflect.ClassTag

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{ScarletFailure, WideFields}

/** Case-class bridge. Column codecs stay here; the public entry points are inline. */
private[scarlet] object Products:

  inline def fromRecords[A <: Product](
      values: Iterable[A],
  )(using mirror: Mirror.ProductOf[A]): Dataset[Row] =
    build(namesOf[A](using mirror), codecsOf[A](using mirror), values)

  inline def read[A <: Product](
      rows: Dataset[Row],
  )(using mirror: Mirror.ProductOf[A]): List[A] =
    materialize(
      namesOf[A](using mirror),
      codecsOf[A](using mirror),
      rows,
      arguments => mirror.fromProduct(productOf(arguments)),
    )

  inline def namesOf[A <: Product](using mirror: Mirror.ProductOf[A]): Vector[String] =
    labels(constValueTuple[mirror.MirroredElemLabels])

  inline def codecsOf[A <: Product](using mirror: Mirror.ProductOf[A]): Vector[ColumnCodec] =
    codecList[mirror.MirroredElemTypes].toVector

  inline def codecList[T <: Tuple]: List[ColumnCodec] =
    inline erasedValue[T] match
      case _: EmptyTuple => Nil
      case _: (head *: tail) => codecOf[head] :: codecList[tail]

  inline def codecOf[T]: ColumnCodec =
    inline erasedValue[T] match
      case _: Int => ColumnCodec.int32(false)
      case _: Long => ColumnCodec.int64(false)
      case _: Float => ColumnCodec.float32(false)
      case _: Double => ColumnCodec.float64(false)
      case _: Boolean => ColumnCodec.bool(false)
      case _: String => ColumnCodec.utf8(false)
      case _: java.lang.Integer => ColumnCodec.int32(true)
      case _: java.lang.Long => ColumnCodec.int64(true)
      case _: java.lang.Float => ColumnCodec.float32(true)
      case _: java.lang.Double => ColumnCodec.float64(true)
      case _: java.lang.Boolean => ColumnCodec.bool(true)
      case _: java.math.BigDecimal => ColumnCodec.decimal(false)
      case _: scala.math.BigDecimal => ColumnCodec.scalaDecimal
      case _: java.time.LocalDate => ColumnCodec.date(false)
      case _: java.time.LocalDateTime => ColumnCodec.localDateTime(false)
      case _: java.time.Instant => ColumnCodec.instant(false)
      case _: java.time.LocalTime => ColumnCodec.time(false)
      case _: java.util.UUID => ColumnCodec.uuid(false)
      case _: Array[Byte] => ColumnCodec.binary(false)
      case _: Option[inner] => ColumnCodec.optional(codecOf[inner])
      case _ =>
        summonFrom {
          case tag: ClassTag[T] =>
            ColumnCodec.unsupported(tag.runtimeClass.getTypeName)
          case _ => ColumnCodec.unsupported("an unsupported type")
        }

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def build[A <: Product](
      names: Vector[String],
      codecs: Vector[ColumnCodec],
      values: Iterable[A],
  ): Dataset[Row] =
    if values == null then throw ScarletFailure.user("the case class rows are null")
    if names.isEmpty then RecordValues.needsField("a case class")
    ColumnCodec.dataset(names, codecs, extracted(values, names.length))._2

  private def materialize[A](
      names: Vector[String],
      codecs: Vector[ColumnCodec],
      rows: Dataset[Row],
      buildOne: Array[Object] => A,
  ): List[A] =
    if names.isEmpty then RecordValues.needsField("a case class")
    val fields = WideFields
      .known(DatasetPlans.plan(rows))
      .getOrElse(throw ScarletFailure.user("the result schema is not known"))
    val indexes = ColumnCodec.align(names, codecs, fields)
    val bindings = ColumnCodec.bindings(names, codecs, indexes)
    rows
      .collect()
      .iterator
      .map { row =>
        buildOne(ColumnCodec.arguments(bindings, row.cells))
      }
      .toList

  // Not inline: the product adapter stays in this module when `read` is inlined outside it.
  private def productOf(values: Array[Object]): Product =
    new ArrayProduct(values)

  private def extracted[A <: Product](values: Iterable[A], arity: Int): Vector[Vector[Object]] =
    values.iterator.map(value => extract(value, arity)).toVector

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def extract(value: Product, arity: Int): Vector[Object] =
    if value == null then throw ScarletFailure.user("a case class row is null")
    // `Product.productElement` is declared as `Any`.
    Vector.tabulate(arity)(index => value.productElement(index).asInstanceOf[Object])

  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def labels(values: Tuple): Vector[String] =
    // Mirrored field labels are string constants. `productIterator` types them as `Any`.
    values.productIterator.map {
      case text: String => text
      case _ => throw ScarletFailure.user("a field label is not a name")
    }.toVector

  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private final class ArrayProduct(values: Array[Object]) extends Product:
    override def canEqual(that: Any): Boolean = false
    override def productArity: Int = values.length
    // `Product` declares this as `Any`.
    override def productElement(index: Int): Any = values(index)
