/*******************************************************************************
 * Copyright (c) 2019. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.async.jdbc.utils

interface DBClient {

    fun get(key: String): String?

    fun set(key: String, value: String)

    fun close()

    fun open()
}
