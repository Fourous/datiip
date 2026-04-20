/*******************************************************************************
 * Copyright (c) 2019. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.async.jdbc.utils

import redis.clients.jedis.Jedis

class JedisClient(val ip: String, val port: Int, val dbIndex: Int) : DBClient {

    private lateinit var jedis: Jedis

    override fun close() {
        jedis.close()
    }

    override fun get(key: String): String? {
        return jedis.get(key)
    }

    override fun set(key: String, value: String) {
        jedis.set(key, value)
    }

    override fun open() {
        jedis = Jedis(ip, port)
        jedis.select(dbIndex)
    }
}
