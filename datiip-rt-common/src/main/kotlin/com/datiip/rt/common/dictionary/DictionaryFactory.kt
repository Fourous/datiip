/**************************************************************************************************
 * Copyright DATIIP. All rights reserved.
 **************************************************************************************************/

package com.datiip.rt.common.dictionary

import com.alibaba.druid.pool.DruidDataSourceFactory
import org.slf4j.LoggerFactory
import java.sql.ResultSet

/**
 * 字典工厂，存储多个字典的数据
 */
object DictionaryFactory {
    /**
     * 字典存储
     */
    private val dicts: MutableMap<String, Dictionary> = mutableMapOf()
    private val logger = LoggerFactory.getLogger(this::class.java.name)
    private val lock = Object()

    /**
     * 删除指定的字典表数据
     */
    fun delete(dictName: String) = synchronized(lock) {
        if (dicts.containsKey(dictName)) {
            dicts.remove(dictName)
        }
    }

    /**
     * 获取指定的字典
     */
    fun getDictionary(dictName: String): Dictionary? = dicts[dictName]

    /**
     * 加载指定的字典表
     */
    fun dictionary(
        resourceName: String,
        keyColumns: List<String>,
        valueColumns: List<String>,
        dataSourceConfig: Map<String, Any>,
        tableName: String
    ): Dictionary? = synchronized(lock) {

        if (dicts.containsKey(resourceName)) {
            return dicts[resourceName]!!
        } else {
            try {
                // open connection
                logger.info("dataSourceConfig:$dataSourceConfig")
                val dataSource = DruidDataSourceFactory.createDataSource(dataSourceConfig)
                // select keyColumns valueColumns from tableName
                val sb = StringBuilder("SELECT ")
                for (column in keyColumns) {
                    sb.append(column.toUpperCase())
                    sb.append(",")
                }
                for (index in valueColumns.indices) {
                    sb.append(valueColumns[index].toUpperCase())
                    if (index != valueColumns.size - 1) {
                        sb.append(",")
                    }
                }
                sb.append(" FROM ${tableName.toUpperCase()}")
                val sql = sb.toString()
                logger.info("sql:$sql")
                val statement = dataSource.connection.prepareStatement(sql)
                logger.info("statement:$statement")
                val resultSet = statement.executeQuery()
                logger.info("resultSet:$resultSet")
                logger.info("resultSet next:${resultSet.next()}")
                val data = mutableListOf<ResultSet>()
                data.add(resultSet)
                val dictionary = Dictionary(resourceName)
                dictionary.load(data, keyColumns, valueColumns)
                dicts[resourceName] = dictionary
                logger.info("Load dictionary $resourceName OK")

                return dictionary
            } catch (ex: Exception) {
                logger.error("Load dictionary $resourceName failed")
            }
            return null
        }
    }
}
