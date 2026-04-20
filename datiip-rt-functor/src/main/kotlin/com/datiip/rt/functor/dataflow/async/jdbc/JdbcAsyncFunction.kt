package com.datiip.rt.functor.dataflow.async.jdbc

import com.alibaba.druid.pool.DruidDataSource
import com.alibaba.druid.pool.DruidDataSourceFactory
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.metadata.model.Datalake
import com.datiip.rt.util.JdbcUtil
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.configuration.Configuration
import org.apache.flink.runtime.concurrent.FutureUtils
import org.apache.flink.streaming.api.functions.async.ResultFuture
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction
import org.apache.flink.types.Row
import org.apache.flink.util.function.SupplierWithException
import org.slf4j.LoggerFactory
import java.util.concurrent.ForkJoinPool
import javax.sql.DataSource

/**
 * created by Xiao Zeng on 2020/12/11
 */
open class JdbcAsyncFunction(val datalake: Datalake, val externalColumns: List<String>, val sql: String, val rowColumnsIndex: List<Int>) : RichAsyncFunction<Row, Row>() {

    private val logger = LoggerFactory.getLogger(JdbcAsyncFunction::class.java)
    private var threadCount: Int = 5
    private lateinit var pool: ForkJoinPool
    lateinit var dataSource: DataSource

    override fun open(parameters: Configuration) {
        val dataSourceConfig = datalake.properties
        logger.info("init jdbc client. $dataSourceConfig")
        dataSource = DruidDataSourceFactory.createDataSource(dataSourceConfig)
        logger.info("jdbc client initialized successfully.")
        pool = ForkJoinPool(threadCount)
    }

    override fun asyncInvoke(value: Row, resultFuture: ResultFuture<Row>) {
        try {
            FutureUtils.supplyAsync(
                SupplierWithException<List<Map<String, Any>>, Exception> {
                    dataSource.connection.use {
                        val sqlData = generateSql(value)
                        logger.info("sql:${sqlData.first}")
                        logger.info("sqlData:${sqlData.second}")
                        val executeQuery = JdbcUtil.executeQuery(it, sqlData.first, sqlData.second)
                        executeQuery
                    }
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
        (dataSource as DruidDataSource).close()
    }

    open fun generateSql(value: Row): Pair<String, List<Any>> {
        val streamData = RowTypeInfos.parse(value)
        val tableDataString = streamData.tableData
        val resultTableName = streamData.resultTableName
        val resultData = streamData.resultData
        val calculateRow = if (resultTableName.isEmpty()) RowUtil.fromTableData(tableDataString) else resultData
        val data = rowColumnsIndex.map {
            calculateRow.getField(it)
        }
        return sql to data
    }

    open fun handleResultSet(value: Row, resultFuture: ResultFuture<Row>, resultSet: List<Map<String, Any>>) {
        val streamData = RowTypeInfos.parse(value)
        val tableName = streamData.tableName
        val modelID = streamData.modelID
        val missionID = streamData.missionID
        val tableDataString = streamData.tableData
        val resultTableName = streamData.resultTableName
        val resultData = streamData.resultData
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
            val result = Row(6)
            result.setField(0, tableName)
            result.setField(1, modelID)
            result.setField(2, missionID)
            result.setField(3, tableDataString)
            result.setField(4, resultTableName)
            result.setField(5, copy)
            result
        }
        val mapSet = mutableSetOf<Row>()
        for (row in map) {
            if(!mapSet.contains(row)){
                mapSet.add(row)
            }
        }
        resultFuture.complete(mapSet)
    }

    open fun handleException(value: Row, resultFuture: ResultFuture<Row>, throwable: Throwable) {
        logger.error(ExceptionUtils.getStackTrace(throwable))
        resultFuture.completeExceptionally(throwable)
    }

    override fun timeout(input: Row, resultFuture: ResultFuture<Row>) {
        asyncInvoke(input, resultFuture)
    }
}

