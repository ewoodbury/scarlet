package com.ewoodbury.scarlet.javaapi.sql

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{BinaryBytes, Row, ScarletFailure}
import com.ewoodbury.scarlet.javaapi.{QueryOptions, ScarletEngine, Table}
import com.ewoodbury.scarlet.sql.{Sql as ScalaSql, SqlParam}

/**
 * The SQL entry for Java hosts: one SELECT over named tables, with Java types at the boundary.
 * Tables are [[com.ewoodbury.scarlet.javaapi.Table]] values keyed by the name the statement
 * references; the result is a [[QueryResult]] — rows for a row projection, a `Long` for a scalar
 * aggregate. Per-query bounds come from [[com.ewoodbury.scarlet.javaapi.QueryOptions]]; an engine
 * overload runs the statement and any row actions on the returned [[QueryResult]] under the
 * engine's conf and runtime without touching the process globals.
 *
 * A statement outside the closed set throws, and the message names the SQL construct. See
 * `docs/SQL-REFERENCE.md` for the supported grammar.
 */
object Sql:

  /** Runs `sql` over `tables` through the process facade and returns the result. */
  def run(sql: String, tables: java.util.Map[String, Table]): QueryResult =
    new QueryResult(ScalaSql.run(sql, toScala(tables)), None)

  /** Like [[run]], with per-query `options` applied to the bind and the returned rows' actions. */
  def run(
      sql: String,
      tables: java.util.Map[String, Table],
      options: QueryOptions,
  ): QueryResult =
    new QueryResult(ScalaSql.run(sql, toScala(tables), QueryOptions.Access.options(options)), None)

  /** Like [[run]] with `params`, with per-query `options` applied to the bind and row actions. */
  def run(
      sql: String,
      tables: java.util.Map[String, Table],
      params: java.util.List[?],
      options: QueryOptions,
  ): QueryResult =
    new QueryResult(
      ScalaSql.run(
        sql,
        toScala(tables),
        decodeAll(params),
        QueryOptions.Access.options(options),
      ),
      None,
    )

  /**
   * Runs `sql` over `tables` under `engine`'s conf and runtime; row actions on the returned
   * [[QueryResult]] also run under `engine`.
   */
  def run(
      engine: ScarletEngine,
      sql: String,
      tables: java.util.Map[String, Table],
  ): QueryResult =
    new QueryResult(
      ScalaSql.run(ScarletEngine.Access.engine(engine), sql, toScala(tables)),
      Some(ScarletEngine.Access.engine(engine)),
    )

  /**
   * Like [[run]], binding each `?` from `params` in order. A value is data, not SQL text. Null,
   * boxed numbers, booleans, strings, `byte[]`, [[java.util.UUID]], [[java.time.LocalDate]],
   * [[java.time.LocalTime]], [[java.time.LocalDateTime]], and [[java.time.Instant]] are accepted.
   * An integral [[java.math.BigDecimal]] is a long. Any other class is refused.
   */
  def run(
      sql: String,
      tables: java.util.Map[String, Table],
      params: java.util.List[?],
  ): QueryResult =
    new QueryResult(ScalaSql.run(sql, toScala(tables), decodeAll(params)), None)

  /** Like [[run]] with `params`, under `engine`. */
  def run(
      engine: ScarletEngine,
      sql: String,
      tables: java.util.Map[String, Table],
      params: java.util.List[?],
  ): QueryResult =
    new QueryResult(
      ScalaSql.run(ScarletEngine.Access.engine(engine), sql, toScala(tables), decodeAll(params)),
      Some(ScarletEngine.Access.engine(engine)),
    )

  /** Like [[run(engine, sql, tables)]], with per-query `options` applied like [[run]]. */
  def run(
      engine: ScarletEngine,
      sql: String,
      tables: java.util.Map[String, Table],
      options: QueryOptions,
  ): QueryResult =
    val bound = ScarletEngine.Access.engine(engine)
    new QueryResult(
      ScalaSql.run(bound, sql, toScala(tables), QueryOptions.Access.options(options)),
      Some(bound),
    )

  /** Like [[run(engine, sql, tables)]], binding `params` with per-query `options`. */
  def run(
      engine: ScarletEngine,
      sql: String,
      tables: java.util.Map[String, Table],
      params: java.util.List[?],
      options: QueryOptions,
  ): QueryResult =
    val bound = ScarletEngine.Access.engine(engine)
    new QueryResult(
      ScalaSql.run(
        bound,
        sql,
        toScala(tables),
        decodeAll(params),
        QueryOptions.Access.options(options),
      ),
      Some(bound),
    )

  /** Returns the stable description of what `sql` will run. Executes nothing. */
  def explain(sql: String, tables: java.util.Map[String, Table]): String =
    ScalaSql.explain(sql, toScala(tables))

  /** Like [[explain]], planned under `engine`'s conf. Executes nothing. */
  def explain(engine: ScarletEngine, sql: String, tables: java.util.Map[String, Table]): String =
    ScalaSql.explain(ScarletEngine.Access.engine(engine), sql, toScala(tables))

  /** Like [[explain]], with `params` bound. The description shows the bound values. */
  def explain(
      sql: String,
      tables: java.util.Map[String, Table],
      params: java.util.List[?],
  ): String =
    ScalaSql.explain(sql, toScala(tables), decodeAll(params))

  /** Like [[explain]] with `params`, planned under `engine`. */
  def explain(
      engine: ScarletEngine,
      sql: String,
      tables: java.util.Map[String, Table],
      params: java.util.List[?],
  ): String =
    ScalaSql.explain(ScarletEngine.Access.engine(engine), sql, toScala(tables), decodeAll(params))

  // The wildcard list is a reference list. Naming that erasure keeps the decoder off `Any`.
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"))
  private def decodeAll(params: java.util.List[?]): Seq[SqlParam] =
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

  private[sql] def scalaTables(
      tables: java.util.Map[String, Table],
  ): Map[String, Dataset[Row]] = toScala(tables)

  private[sql] def scalaParams(params: java.util.List[?]): Seq[SqlParam] = decodeAll(params)

  private def toScala(
      tables: java.util.Map[String, Table],
  ): Map[String, Dataset[Row]] =
    def convert(
        iterator: java.util.Iterator[java.util.Map.Entry[String, Table]],
        acc: Map[String, Dataset[Row]],
    ): Map[String, Dataset[Row]] =
      if !iterator.hasNext then acc
      else
        val entry = iterator.next()
        convert(iterator, acc + (entry.getKey -> Table.Access.collection(entry.getValue)))
    convert(tables.entrySet().iterator(), Map.empty)
