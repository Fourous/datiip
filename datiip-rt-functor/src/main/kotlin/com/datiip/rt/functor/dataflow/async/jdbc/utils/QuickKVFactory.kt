/*******************************************************************************
 * Copyright (c) 2019. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.async.jdbc.utils

import java.util.Properties

object QuickKVFactory {

    private val quickKVs: MutableMap<String, QuickKV<*, *>> = mutableMapOf()
    private val lock = java.lang.Object()

    fun delete(name: String) = synchronized(lock) {
        val quickKV = quickKVs[name]
        if (quickKV != null) {
            quickKV.close()
            quickKVs.remove(name)
        }
    }

    @Suppress("UNCHECKED_CAST")
    fun <K, V> getRedisQuickKV(
			name: String,
			builder: ValueBuilder<V>,
			properties: Properties
    ): QuickKV<K, V> = synchronized(lock) {
        if (quickKVs.containsKey(name)) {1
            return quickKVs[name] as QuickKV<K, V>
        }

        val isCluster = when (properties.getProperty("redis.clusterEnabled", "true").toLowerCase()) {
            "true" -> true
            else -> false
        }

        val hosts: String = properties.getProperty("redis.hosts", "")
        if (hosts.isEmpty()) {
            throw IllegalArgumentException("redis.hosts can not be empty.")
        }

        val db = when (isCluster) {
            false -> {
                val ipInfo = hosts.split(":".toRegex())
                val dbIndex = properties.getProperty("redis.db.index", "0")
                JedisClient(ipInfo[0], ipInfo[1].toInt(), dbIndex.toInt())
            }
            else -> JedisClusterClient(hosts)
        }

        val quickKV = QuickKV<K, V>(name, db, builder, properties)
        quickKVs[name] = quickKV
        quickKV.open()

        return quickKV
    }
}
