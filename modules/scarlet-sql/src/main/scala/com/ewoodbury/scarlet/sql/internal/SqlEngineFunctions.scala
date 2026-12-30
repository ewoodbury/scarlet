package com.ewoodbury.scarlet.sql.internal

import java.util.{Collections, WeakHashMap}

import com.ewoodbury.scarlet.api.ScarletEngine
import com.ewoodbury.scarlet.javaapi.sql.SqlFunctions

/** Functions attached to a Scala [[ScarletEngine]] by the SQL extension. Keys are weak. */
private[scarlet] object SqlEngineFunctions:

  private val attached: java.util.Map[ScarletEngine, SqlFunctions] =
    Collections.synchronizedMap(new WeakHashMap[ScarletEngine, SqlFunctions]())

  def attach(engine: ScarletEngine, functions: SqlFunctions): Unit =
    val checked = Option(functions).getOrElse {
      throw new IllegalArgumentException("SQL functions must not be null")
    }
    val _ = attached.put(engine, checked)

  def of(engine: ScarletEngine): SqlFunctions =
    Option(attached.get(engine)).getOrElse(SqlFunctions.empty)
