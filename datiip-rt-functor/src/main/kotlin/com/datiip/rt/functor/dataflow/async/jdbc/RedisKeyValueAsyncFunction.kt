package com.datiip.rt.functor.dataflow.async.jdbc

import com.alibaba.druid.pool.DruidDataSource
import com.alibaba.druid.pool.DruidDataSourceFactory
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.async.jdbc.utils.QuickKVFactory
import com.datiip.rt.functor.dataflow.async.jdbc.utils.StringValueBuilder
import com.datiip.rt.metadata.model.Datalake
import com.datiip.rt.util.JdbcUtil
import com.datiip.site.util.quickkv.LRULinkedHashMap
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.configuration.Configuration
import org.apache.flink.runtime.concurrent.FutureUtils
import org.apache.flink.streaming.api.functions.async.ResultFuture
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction
import org.apache.flink.types.Row
import org.apache.flink.util.function.SupplierWithException
import org.redisson.Redisson
import org.redisson.api.RedissonClient
import org.redisson.config.Config
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.util.concurrent.ForkJoinPool
import javax.sql.DataSource
import java.time.LocalDateTime
import java.time.ZoneOffset
import java.util.*
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.locks.ReentrantLock

/**
 * created by Xiao Zeng on 2020/12/11
 */
open class RedisKeyValueAsyncFunction(val correlationColumns: List<String>,
                                      val properties: Properties, val indices1: List<Int>,
                                    val keyPrefix: String, val keySeperator: String) : RichAsyncFunction<Row, Row>() {

    private val logger = LoggerFactory.getLogger(RedisKeyValueAsyncFunction::class.java)
    private var threadCount: Int = 5
    private lateinit var pool: ForkJoinPool

    override fun open(parameters: Configuration) {
        logger.info("jdbc client initialized successfully.")
        pool = ForkJoinPool(threadCount)
    }

    override fun asyncInvoke(value: Row, resultFuture: ResultFuture<Row>) {
        try {
            val instanceId = properties.getProperty("instanceId")
            val quickKV = QuickKVFactory.getRedisQuickKV<String, String>(instanceId, StringValueBuilder(), properties)
            FutureUtils.supplyAsync(
                SupplierWithException<Map<String, Any>, Exception> {
                    val map = mutableMapOf<String, String>()
                    var pair = generateData(value)
                    var columns = pair.first
                    var values = pair.second
                    val length = columns.indices
                    for (i in length) {
                        val key = keyPrefix + keySeperator + values[i]
                        val value = quickKV.get(key)?: ""
                        map.put(key, value)
                    }
                    map
                },
                pool
            ).thenApply {
                handleResultSet(value, resultFuture, it)
            }.exceptionally {
                handleException(value, resultFuture, it)
            }
        } catch (e: Exception) {
            logger.error(ExceptionUtils.getStackTrace(e))
            e.printStackTrace()
        }
    }

    override fun close() {
        pool.shutdown()
       // (dataSource as DruidDataSource).close()
    }


    open fun generateData(value: Row): Pair<List<Any>, List<Any>> {
        val streamData = RowTypeInfos.parse(value)
        val tableDataString = streamData.tableData
        val resultTableName = streamData.resultTableName
        val resultData = streamData.resultData
        val calculateRow = if (resultTableName.isEmpty()) RowUtil.fromTableData(tableDataString) else resultData
        val data = indices1.map {
            calculateRow.getField(it)
        }
        return correlationColumns to data
    }

    open fun handleResultSet(value: Row, resultFuture: ResultFuture<Row>, resultMap: Map<String, Any>) {
        val streamData = RowTypeInfos.parse(value)
        val tableName = streamData.tableName
        val modelID = streamData.modelID
        val missionID = streamData.missionID
        val tableDataString = streamData.tableData
        val resultTableName = streamData.resultTableName
        val resultData = streamData.resultData
        val newRecall = streamData.recallDescribe

        val resultList = mutableListOf<String>()
        resultMap.forEach {
            resultList.add(it.value.toString())
        }
        val copy = Row.copy(resultData)
        var i = resultList.size
        var index = copy.arity
        while (i > 0) {
            copy.setField(--index, resultList[--i])
        }
        val result = Row(7)
        result.setField(0, tableName)
        result.setField(1, modelID)
        result.setField(2, missionID)
        result.setField(3, tableDataString)
        result.setField(4, resultTableName)
        result.setField(5, copy)
        result.setField(6, newRecall)
        val map = mutableListOf<Row>()
        map.add(result)
        val mapSet = mutableSetOf<Row>()
        for (row in map) {
            if(!mapSet.contains(row)){
                mapSet.add(row)
            }
        }
        resultFuture.complete(mapSet)
    }

    override fun timeout(input: Row, resultFuture: ResultFuture<Row>) {
        asyncInvoke(input, resultFuture)
    }

    open fun handleException(value: Row, resultFuture: ResultFuture<Row>, throwable: Throwable) {
        logger.error(ExceptionUtils.getStackTrace(throwable))
        resultFuture.completeExceptionally(throwable)
    }
}

