/**************************************************************************************************
 * Copyright DATIIP. All rights reserved.
 **************************************************************************************************/

package com.datiip.rt.common.dictionary

import org.slf4j.LoggerFactory
import java.io.Serializable
import java.sql.ResultSet

/**
 * 字典
 */
class Dictionary(val name: String) : Serializable {
    // 字典数据存储
    private val dictMap: MutableMap<String, List<String>> = mutableMapOf()
    private val logger = LoggerFactory.getLogger(this::class.java.name)

    /**
     * 获取所有的字典key以及数据
     */
    fun dict(): Map<String, List<String>> = dictMap.toMap()

    /**
     * 获取指定key的数据
     */
    fun get(key: String): List<String>? = dictMap[key]

    /**
     * 加载字典表集合
     * 根据字典字段拼接成key，value为对应的数据
     */
    fun load(resultSet: List<ResultSet>, keyColumns: List<String>, valueColumns: List<String>) {
        // key: basestation_id
        // value: lat lon
        logger.info("keyColumns:$keyColumns")
        logger.info("valueColumns:$valueColumns")
        resultSet.forEach { result ->
            val key = keyColumns.joinToString(",") {
                result.getString(it.toUpperCase())
            }

            val value = valueColumns.map {
                result.getString(it.toUpperCase())
            }
            dictMap[key] = value
            logger.info("key:value 222$key:$value")
        }
    }
}
