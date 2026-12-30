package com.ewoodbury.scarlet.sql.internal

import java.util.{Collections, WeakHashMap}

import com.ewoodbury.scarlet.api.ScarletEngine
import com.ewoodbury.scarlet.core.internal.ScarletFailure
import com.ewoodbury.scarlet.javaapi.sql.SqlFunctions

/** Functions attached to a Scala [[ScarletEngine]] by the SQL extension. Keys are weak. */
private[scarlet] object SqlEngineFunctions:

  private val attached: java.util.Map[ScarletEngine, SqlFunctions] =
    Collections.synchronizedMap(new WeakHashMap[ScarletEngine, SqlFunctions]())

  def attach(engine: ScarletEngine, functions: SqlFunctions): Unit =
    val checkedEngine = Option(engine).getOrElse {
      throw ScarletFailure.user("engine must not be null")
    }
    val checkedFunctions = Option(functions).getOrElse {
      throw ScarletFailure.user("SQL functions must not be null")
    }
    val _ = attached.put(checkedEngine, checkedFunctions)

  def of(engine: ScarletEngine): SqlFunctions =
    Option(engine).flatMap(found => Option(attached.get(found))).getOrElse(SqlFunctions.empty)
