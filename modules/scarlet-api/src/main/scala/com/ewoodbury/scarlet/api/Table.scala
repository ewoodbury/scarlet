package com.ewoodbury.scarlet.api

import com.ewoodbury.scarlet.core.Row

/** A table is a [[Dataset]] of rows. SQL and the readers speak this type. */
type Table = Dataset[Row]
