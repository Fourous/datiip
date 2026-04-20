/*******************************************************************************
 * Copyright (c) 2019. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.async.jdbc.utils

import redis.clients.jedis.HostAndPort
import redis.clients.jedis.JedisCluster

class JedisClusterClient(val clusterInfo: String) : DBClient {

    private lateinit var cluster: JedisCluster

    override fun close() {
        cluster.close()
    }

    override fun get(key: String): String? {
        return cluster.get(key)
    }

    override fun set(key: String, value: String) {
        cluster.set(key, value)
    }

    override fun open() {
        val clusterNodes = clusterInfo.split(",").asSequence().map { host ->
            val hostInfo = host.split(":")
            val ip = hostInfo[0]
            val port = hostInfo[1].toInt()
            HostAndPort(ip, port)
        }.toSet()

        cluster = JedisCluster(clusterNodes)
    }
}
