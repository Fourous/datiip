package com.datiip.rt.functor.dataflow.async.jdbc

import com.alibaba.druid.pool.DruidDataSource
import com.alibaba.druid.pool.DruidDataSourceFactory
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.metadata.model.Datalake
import org.apache.camel.com.googlecode.concurrentlinkedhashmap.ConcurrentLinkedHashMap
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.async.ResultFuture
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction
import org.apache.flink.types.Row
import org.redisson.Redisson
import org.redisson.api.RedissonClient
import org.redisson.config.Config
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.util.concurrent.ForkJoinPool
import javax.sql.DataSource
import java.time.ZoneOffset
import java.util.*
import java.util.concurrent.locks.ReentrantLock

/**
 * created by Xiao Zeng on 2020/12/11
 */
open class JdbcCacheAsyncFunction(val datalake: Datalake, val externalColumns: List<String>, val externalColumnsName: List<String>,
                                  val sql: String, val preSql: String,
                                  val rowColumnsIndex: List<Int>, val resourceID: String,
                                  val cacheExpire: Long,
                                  val capacity: Int, val redisConfig: String) : RichAsyncFunction<Row, Row>() {

    private val logger = LoggerFactory.getLogger(JdbcAsyncFunction::class.java)
    private var threadCount: Int = 5
    private lateinit var pool: ForkJoinPool
    lateinit var dataSource: DataSource
    @Transient
    private lateinit var redission: RedissonClient
    private val zone = ZoneOffset.of("+8")
    private val lock = ReentrantLock()

    companion object {
        private val cacheMap: HashMap<String, ConcurrentLinkedHashMap<String, Map<String, Any>>> = HashMap()

        @Synchronized
        fun secCheckCacheMapIsNull(logger: Logger, redission: RedissonClient,
                                   resourceID: String, value: Row, resultFuture: ResultFuture<Row>, columnData: Pair<List<Any>, List<Any>>) {
            //lock.lock()
            val columns = columnData.first
            var tmp = ""
            for (i in columns) {
                tmp += i
            }
            if (cacheMap[resourceID + tmp].isNullOrEmpty()) {
                var keys = redission.keys.getKeysByPattern(resourceID + "_*")
                for (key in keys) {
                    var list = redission.getBucket<List<Map<String, Any>>>(key).get()
                    logger.info(key + "list length=============================" + list.size)
                    setCache(30000, ZoneOffset.of("+8"), 1000000, resourceID, list, columnData)
                    logger.info("length over=============================" + (cacheMap[resourceID + tmp]?.keys?.size
                        ?: 0))
                }
            }
        }

        @Synchronized
        fun setCache(cacheExpire: Long, zone: ZoneOffset, capacity: Int,
                     resourceID: String, list: List<Map<String, Any>>,
                     columnData: Pair<List<Any>, List<Any>>) {

            val columns = columnData.first
            var allcolumn = ""
            for (i in columns) {
                allcolumn += i
            }
            if (!cacheMap.containsKey(resourceID + allcolumn)) {
                val cacheValueMap = ConcurrentLinkedHashMap.Builder<String, Map<String, Any>>()
                    .maximumWeightedCapacity(capacity.toLong()).build()
                list.forEach {
                    var tmp = ""
                    for (i in columns) {
                        tmp = tmp + i + it[i]
                    }
                    val hascode = tmp.hashCode().toString()
                    cacheValueMap?.set(hascode, it)
                }
                cacheMap[resourceID + allcolumn] = cacheValueMap
            } else {
                val cacheValueMap: ConcurrentLinkedHashMap<String, Map<String, Any>>? = cacheMap[resourceID + allcolumn]
                list.forEach {
                    var tmp = ""
                    for (i in columns) {
                        tmp = tmp + i + it[i]
                    }
                    val hascode = tmp.hashCode().toString()
                    cacheValueMap?.set(hascode, it)
                }
            }

        }

    }

    override fun open(parameters: Configuration) {
        val dataSourceConfig = datalake.properties
        logger.info("init jdbc client. $dataSourceConfig")
        dataSource = DruidDataSourceFactory.createDataSource(dataSourceConfig)
        logger.info("jdbc client initialized successfully.")
        val config = Config.fromJSON(redisConfig)
        redission = Redisson.create(config)
        pool = ForkJoinPool(threadCount)
    }

    override fun asyncInvoke(value: Row, resultFuture: ResultFuture<Row>) {
        val referenceValue = Integer.toHexString(System.identityHashCode(cacheMap))
        val columnData = generateData(value)
        val columns = columnData.first
        var tmpcol = ""
        for (i in columns) {
            tmpcol += i
        }
        logger.info("cacheMap+cacheMap+cacheMap+cacheMap3:${cacheMap.javaClass.canonicalName}@${referenceValue}")
        checkCacheMapIsNull(resourceID, value, resultFuture, columnData)
        //logger.info("cacheMap[resourceID].isNullOrEmpty() : ${cacheMap[resourceID].isNullOrEmpty()}")
        var resList: List<Map<String, Any>> = mutableListOf()
        if (!cacheMap[resourceID + tmpcol].isNullOrEmpty()) {
            resList = getCacheList(columnData)
        }
        if (resList.isNotEmpty()) {
            logger.info("${resourceID + tmpcol} have match Data in cache")
            handleResultSet(value, resultFuture, resList.subList(0, 1))
        } else {
            logger.info("${resourceID + tmpcol} no match data")
            val columns1 = columnData.first
            val datas = columnData.second
            var tmp = ""
            for (i in columns1.indices) {
                tmp = tmp + columns1[i] + datas[i]
            }
            /**
             * redis中存数据库中的数据，key值待定，暂时用resourceID+列名+值，例如
             * R-440100-1000000080ci1usernameadmin 含义是 资源ID等于R-440100-1000000080 ci等于1 username等于admin的数据
             */
            val map = redission.getBucket<Map<String, Any>>(resourceID + tmp).get()
            val list = mutableListOf<Map<String, Any>>()
            list.add(map)
            setCache(30000, ZoneOffset.of("+8"), 1000000, resourceID, list, columnData)
            handleResultSet(value, resultFuture, list)
        }
    }

    override fun close() {
        pool.shutdown()
        (dataSource as DruidDataSource).close()
    }

    private fun checkCacheMapIsNull(resourceID: String, value: Row, resultFuture: ResultFuture<Row>, columnData: Pair<List<Any>, List<Any>>) {
        val columns = columnData.first
        var tmpcol = ""
        for (i in columns) {
            tmpcol += i
        }
        if (cacheMap[resourceID + tmpcol].isNullOrEmpty()) {
            secCheckCacheMapIsNull(logger, redission, resourceID, value, resultFuture, columnData)
        }
    }


    open fun generateData(value: Row): Pair<List<Any>, List<Any>> {
        val streamData = RowTypeInfos.parse(value)
        val tableDataString = streamData.tableData
        val resultTableName = streamData.resultTableName
        val resultData = streamData.resultData
        val calculateRow = if (resultTableName.isEmpty()) RowUtil.fromTableData(tableDataString) else resultData
        val data = rowColumnsIndex.map {
            calculateRow.getField(it)
        }
        return externalColumnsName to data
    }

    open fun handleResultSet(value: Row, resultFuture: ResultFuture<Row>, resultSet: List<Map<String, Any>>) {
        val streamData = RowTypeInfos.parse(value)
        val tableName = streamData.tableName
        val modelID = streamData.modelID
        val missionID = streamData.missionID
        val tableDataString = streamData.tableData
        val resultTableName = streamData.resultTableName
        val resultData = streamData.resultData
        val newRecall = streamData.recallDescribe
        val map = resultSet.map {
            val resultList = externalColumns.map { columnName ->
                it[columnName]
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
            result
        }
        val mapSet = mutableSetOf<Row>()
        for (row in map) {
            if (!mapSet.contains(row)) {
                mapSet.add(row)
            }
        }
        resultFuture.complete(mapSet)
    }

    override fun timeout(input: Row, resultFuture: ResultFuture<Row>) {
        asyncInvoke(input, resultFuture)
    }

    private fun getCacheList(columnData: Pair<List<Any>, List<Any>>): List<Map<String, Any>> {
        //logger.info("${resourceID} have data in cache")
        //如果缓存里面有数据，则先从缓存里面找
        val columns = columnData.first
        val datas = columnData.second
        var allcolumn = ""
        for (i in columns) {
            allcolumn += i
        }
        val resList: MutableList<Map<String, Any>> = mutableListOf()
        val cacheValueMap: ConcurrentLinkedHashMap<String, Map<String, Any>>? = cacheMap[resourceID + allcolumn]

        var tmp = ""
        for (i in columns.indices) {
            tmp = tmp + columns[i] + datas[i]
        }
        val hascode = tmp.hashCode().toString()
        if (cacheValueMap != null) {
            val map = cacheValueMap[hascode]
            if (map != null) {
                resList.add(map)
            }
        }
        return resList
    }
}

