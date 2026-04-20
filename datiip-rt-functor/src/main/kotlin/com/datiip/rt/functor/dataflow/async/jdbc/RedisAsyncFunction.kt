package com.datiip.rt.functor.dataflow.async.jdbc

import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.configuration.Configuration
import org.apache.flink.runtime.concurrent.FutureUtils
import org.apache.flink.streaming.api.functions.async.ResultFuture
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction
import org.apache.flink.types.Row
import org.apache.flink.util.function.SupplierWithException
import org.redisson.Redisson
import org.redisson.api.RedissonClient
import org.redisson.client.codec.StringCodec
import org.redisson.config.Config
import org.slf4j.LoggerFactory
import java.util.concurrent.ForkJoinPool

open class RedisAsyncFunction( val rowColumnsIndex: List<Int>,val resourceID: String, val redisColumnsIndex: List<Int>, private val configJson: String) : RichAsyncFunction<Row, Row>() {


    private val logger = LoggerFactory.getLogger(RedisAsyncFunction::class.java)
    //构建redis异步客户端
    @Transient
    private lateinit var redission : RedissonClient
    private lateinit var pool: ForkJoinPool
    private var threadCount: Int = 5

    override fun open(parameters: Configuration) {
        logger.info("init redis client.........")
        redission = Redisson.create(Config.fromJSON(configJson))
        logger.info("redis client initialized successfully.")
        pool = ForkJoinPool(threadCount)
    }

    override fun asyncInvoke(value: Row, resultFuture: ResultFuture<Row>) {
        try {
            FutureUtils.supplyAsync(
                SupplierWithException<List<List<String>>, Exception> {
                    val data = getRowData(value)
                    val redisValues = getRedisValues()
                    val streamData = RowTypeInfos.parse(value)
                    val tableDataString = streamData.tableData
                    val resultDataSize = streamData.resultData.arity
                    val tableDataSize = RowUtil.fromTableData(tableDataString).arity
                    val resultList = redisValues.map {
                        var outList = emptyList<String>()
                        val redisCorrectionConditionData = if(it.size == resultDataSize - tableDataSize) redisColumnsIndex.map { index -> it[index] } else emptyList()
                        if (eqList(data, redisCorrectionConditionData)) {
                            outList = it
                        }
                        outList
                    }
                    val notEmptyResult = mutableListOf<List<String>>()
                    resultList.forEach {
                        if(it.isNotEmpty()){
                            notEmptyResult.add(it)
                        }
                    }
                    notEmptyResult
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

    private fun eqList(data: List<String>, correctionData: List<String>): Boolean {
        var bl = true
        if(data.isEmpty() && correctionData.isEmpty()){
            return true
        }
        if(data.isEmpty() || correctionData.isEmpty()){
            return false
        }
        if(data.size == correctionData.size){
            for (i in data.indices){
                if(data[i] == correctionData[i]){
                    continue
                }else{
                    bl = false
                    break
                }
            }
        }else{
            bl = false
        }
        return bl
    }

    open fun handleResultSet(value: Row, resultFuture: ResultFuture<Row>, resultSet: List<List<String>>) {
        if (resultSet.isEmpty()){
            return
        }
        logger.info("resultSet:$resultSet")
        val streamData = RowTypeInfos.parse(value)
        val tableName = streamData.tableName
        val modelID = streamData.modelID
        val missionID = streamData.missionID
        val tableDataString = streamData.tableData
        val resultTableName = streamData.resultTableName
        val resultData = streamData.resultData
        val resultList = resultSet.map {
            val copy = Row.copy(resultData)
            var i = it.size
            var index = copy.arity
            while (i > 0) {
                copy.setField(--index, it[--i])
            }
            val result = Row(6)
            result.setField(0, tableName)
            result.setField(1, modelID)
            result.setField(2, missionID)
            result.setField(3, tableDataString)
            result.setField(4, resultTableName)
            result.setField(5, copy)
            result
        }
        resultFuture.complete(resultList)
    }

    private fun getRedisValues(): List<List<String>> {
        val rList = redission.getList<String>(resourceID, StringCodec()).toList()
        val valuesList = mutableListOf<List<String>>()
        if(rList.isNotEmpty()){
            for(str in rList){
                val values = str.split(",")
                logger.info("redis values:$values")
                valuesList.add(values)
            }
        }
        return valuesList
    }

    private fun getRowData(value: Row): List<String> {
        val streamData = RowTypeInfos.parse(value)
        val tableDataString = streamData.tableData
        val resultTableName = streamData.resultTableName
        val resultData = streamData.resultData
        val calculateRow = if (resultTableName.isEmpty()) RowUtil.fromTableData(tableDataString) else resultData
        return rowColumnsIndex.map {
            calculateRow.getField(it) as String
        }
    }

    open fun handleException(value: Row, resultFuture: ResultFuture<Row>, throwable: Throwable) {
        logger.error(ExceptionUtils.getStackTrace(throwable))
        resultFuture.completeExceptionally(throwable)
    }

    override fun close() {
        pool.shutdown()
        if(!redission.isShutdown){
            redission.shutdown()
        }
    }

    override fun timeout(input: Row, resultFuture: ResultFuture<Row>) {
        asyncInvoke(input, resultFuture)
    }

}
