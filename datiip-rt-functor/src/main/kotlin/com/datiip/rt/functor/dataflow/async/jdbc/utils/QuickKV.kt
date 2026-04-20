/*******************************************************************************
 * Copyright (c) 2019. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.async.jdbc.utils
import com.datiip.rt.functor.dataflow.async.jdbc.JdbcAsyncFunction
import com.datiip.site.util.quickkv.LRULinkedHashMap
import org.slf4j.LoggerFactory
import java.time.LocalDateTime
import java.time.ZoneOffset
import java.util.Properties
import java.util.concurrent.locks.ReentrantReadWriteLock
import kotlin.concurrent.read
import kotlin.concurrent.write

interface ValueBuilder<V> {
        fun fromString(sValue: String): V?
}

class QuickKV<K, V>(
    val name: String,
    private val client: DBClient,
    private val builder: ValueBuilder<V>,
    properties: Properties
) {
    private data class CacheValue<V>(val expireTime: Long, val value: V?)
    private val logger = LoggerFactory.getLogger(QuickKV::class.java)
    private val cacheExpire: Long = properties.getProperty("cacheExpire", "3600").toLong()
    private val failCacheExpire: Long = properties.getProperty("failCacheExpire", "60").toLong()
    private val cache: LRULinkedHashMap<String, CacheValue<V>> = LRULinkedHashMap(
            properties.getProperty("capacity", "100000").toInt())

    private val lock = ReentrantReadWriteLock(false)
    //private val logger = Logger(this::class.java.name)
    private val zone = ZoneOffset.of("+8")

    fun open() {
        client.open()
    }

    fun close() {
        cache.clear()
        client.close()
    }

    private fun getFromDB(key: String): CacheValue<V> {
        var sValue: String? = null
        try {
             sValue = client.get(key)
        } catch (ex: Exception) {
            //logger.logError(ex) { "db get option failed" }
        }

        if (sValue != null) {
            try {
                return CacheValue(LocalDateTime.now().toEpochSecond(zone) + cacheExpire, builder.fromString(sValue))
            } catch (ex: Exception) {
               // logger.logError { "Wrong value format: $sValue" }
            }
        }

        return CacheValue(LocalDateTime.now().toEpochSecond(zone) + failCacheExpire, null)
    }

    private fun updateDB(key: String, value: V) {
        try {
            client.set(key, value.toString())
        } catch (ex: Exception) {
           // logger.logError(ex) { "Redis set option failed" }
        }
    }

    fun get(key: K): V? {
        val sKey = key.toString()
        var value = lock.read { cache[sKey] }
        logger.info("sKey:${sKey} cache value=${value}")
        if (value == null || value.expireTime < LocalDateTime.now().toEpochSecond(zone)) {
            logger.info("sKey:${sKey} no data in cache,search in redis")
            value = getFromDB(sKey)
            lock.write { cache[sKey] = value }
        }

        return value.value
    }

    fun set(key: K, value: V) {
        val sKey = key.toString()
        val old = lock.read { cache[sKey] }
        if (value != old?.value) {
            val newValue = CacheValue(LocalDateTime.now().toEpochSecond(zone) + cacheExpire, value)
            lock.write { cache[sKey] = newValue }
            val oldInDB = getFromDB(sKey)
            if (value != oldInDB.value) {
                updateDB(sKey, value)
            }
        }
    }
}
