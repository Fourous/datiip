/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.outlet

import com.alibaba.druid.pool.DruidDataSourceFactory
import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.common.function.metric.BatchSinkFunction
import com.datiip.rt.common.function.metric.MetricCounter
import com.datiip.rt.common.function.metric.MetricExtractFunction
import com.datiip.rt.common.function.metric.RedisSinkFunction
import com.datiip.rt.functor.dataflow.LoaderBroadCastFunctor
import com.datiip.rt.functor.outlet.ice.IceClient
import com.datiip.rt.functor.outlet.jdbc.JdbcClient
import com.datiip.rt.metadata.Table
import com.datiip.rt.metadata.model.Outlet
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.commons.compress.utils.Lists
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction
import org.apache.flink.streaming.api.functions.sink.SinkFunction
import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.io.Serializable
import javax.sql.DataSource

/**
 * loader数据入库与异步通知算子的功能性算子
 * 用于oracle数据写入、ice异步通知
 *
 * created by Xiao Zeng on 2020/4/13
 */
class LoaderOutletFunctor(val modelID: String, val outlet: Outlet) : OutletFunctor {
    private val logger1 = LoggerFactory.getLogger(LoaderOutletFunctor::class.java)

    override fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ) {
        logger1.info("LoaderOutletFunctor.invoke")
        val (dataflowName, streamName) = outlet.depends[0]
        val inFlinkStream = inputStreams[dataflowName]?.get(streamName)
            ?: throw IllegalArgumentException("Input stream not found")

        val dataStream = inFlinkStream.dataStream
        val keyedStream = dataStream.keyBy("resultTableName")
        addOracleSink(keyedStream)
        addNotifySideOuputSink(keyedStream)
    }

    override fun invoke2(inputStreams: Map<String, Map<String, FlinkStream<Row>>>, missionStream: DataStream<ObjectNode>): Map<String, FlinkStream<Row>> {
        val (dataflowName, streamName) = outlet.depends[0]
        val inFlinkStream = inputStreams[dataflowName]?.get(streamName)
            ?: throw IllegalArgumentException("Input stream not found")
        return mapOf(dataflowName to inFlinkStream)
    }

    /**
     * oracle数据写入
     *
     * @param dataStream flink流
     */
    private fun addOracleSink(dataStream: DataStream<Row>) {
        logger1.info("LoaderOutletFunctor.addOracleSink")
        val inputTypeInfo = dataStream.type as RowTypeInfo
        val modelIDIndex = inputTypeInfo.getFieldIndex("modelID")
        if (modelIDIndex == -1) {
            throw IllegalArgumentException("No modelID field in dataStream")
        }

        val missionIDIndex = inputTypeInfo.getFieldIndex("missionID")
        if (missionIDIndex == -1) {
            throw IllegalArgumentException("No missionID field in dataStream")
        }

        val tableNameIndex = inputTypeInfo.getFieldIndex("tableName")
        if (tableNameIndex == -1) {
            throw IllegalArgumentException("No tableName field in dataStream")
        }

        val tableDataIndex = inputTypeInfo.getFieldIndex("tableData")
        if (tableDataIndex == -1) {
            throw IllegalArgumentException("No tableData field in dataStream")
        }

        val resultTableNameIndex = inputTypeInfo.getFieldIndex("resultTableName")
        if (resultTableNameIndex == -1) {
            throw IllegalArgumentException("No resultTableName field in dataStream")
        }

        val resultDataIndex = inputTypeInfo.getFieldIndex("resultData")
        if (resultDataIndex == -1) {
            throw IllegalArgumentException("No resultData field in dataStream")
        }

        val recallDescribeIndex = inputTypeInfo.getFieldIndex("recallDescribe")
        if (resultDataIndex == -1) {
            throw IllegalArgumentException("No recallDescribe field in dataStream")
        }

        val tableIndex = inputTypeInfo.getFieldIndex("table")
        if (tableIndex == -1) {
            throw IllegalArgumentException("No table field in dataStream")
        }

        /**
         * 数据库配置信息
         */
        val dataSourceConfig = outlet.datalake.properties.toMap()

        val time = ApplicationConfig.loaderTime

        dataStream.timeWindowAll(Time.seconds(time))
            .process(object : ProcessAllWindowFunction<Row, List<Row>, TimeWindow>() {
                override fun process(ctx: Context, iteratorRow: MutableIterable<Row>, out: Collector<List<Row>>) {
                    val list = Lists.newArrayList<Row>(iteratorRow.iterator())
                    if (list.size > 0) {
                        out.collect(list)
                    }
                }
            })
            .addSink(object : Serializable, RichSinkFunction<List<Row>>() {

                private lateinit var datasource: DataSource

                val count = ApplicationConfig.loaderSize

                /**
                 * 初始化oracle数据源
                 *
                 * @param parameters flink配置
                 */
                override fun open(parameters: Configuration) {
                    logger.info("init jdbc client")
                    datasource = DruidDataSourceFactory.createDataSource(dataSourceConfig)
                }

                private val logger = LoggerFactory.getLogger(LoaderOutletFunctor::class.java)

                override fun invoke(values: List<Row>, context: SinkFunction.Context<*>) {
                    try {
                        val groupValues = values.groupBy { it.getField(resultTableNameIndex) as String }
                        var num = 0
                        groupValues.forEach { (resultTableName, rows) ->
                            val datas = mutableListOf<List<Any>>()
                            for (value in rows) {
                                val tableName = value.getField(tableNameIndex) as String
                                val modelID = value.getField(modelIDIndex) as String
                                val missionID = value.getField(missionIDIndex) as String
                                val tableData = value.getField(tableDataIndex) as String
                                val resultDataString = value.getField(resultDataIndex) as String
                                logger.info("resultDataString------------${resultDataString}")
                                val resultData = if (resultDataString.isEmpty()) {
                                    listOf()
                                } else {
                                    resultDataString.split("|++|")
                                }
                                val recallDescribe = value.getField(recallDescribeIndex) as String

                                val table: Table = value.getField(tableIndex) as Table
                                //val resultTableName = value.getField(resultTableNameIndex) as String
                                /* 如果数据项少于数据库column数量，数据将无法入库，直接丢弃 */
                                logger.info("check table and data length.")
                                logger.info("resultData.size---------${resultData.size}")
                                logger.info("table.columns.size----------${table.columns.size}")
                                if (table.columns.size != resultData.size + 6 && table.columns.size != resultData.size) return
                                /* 取出需要入到结果表中的数据 */
                                val data: MutableList<Any> = mutableListOf()
                                if (table.columns.size == resultData.size + 6) {
                                    /* 添加任务相关信息，便于查询各自的中标数据 */
                                    data.add(tableName)
                                    data.add(modelID)
                                    data.add(missionID)
                                    data.add(tableData)
                                    data.add(resultTableName)
                                    for (index in resultData.indices) {
                                        data.add(resultData[index])
                                    }
                                    data.add(recallDescribe)
                                }
                                if (table.columns.size == resultData.size) {
                                    /* 添加任务相关信息，便于查询各自的中标数据 */
                                    for (index in resultData.indices) {
                                        data.add(resultData[index])
                                    }
                                }

                                datas.add(data)

                                if (datas.size % count == 0) {
                                    num += 1
                                    logger.info("the $num time----the amount of data reaches ${count},insert data into db.")
                                    datasource.connection.use {
                                        JdbcClient(it).insert(resultTableName, table.columns, datas)
                                    }
                                    datas.clear()
                                }
                                logger.info("===========$resultTableName=========")
                                logger.info("--------------rows.size:${rows.size}---------------------")
                                logger.info("--------------values.size:${values.size}---------------------")
                                if (num * count + datas.size == rows.size) {
                                    logger.info("-----begin insert data into db.----")
                                    datasource.connection.use {
                                        JdbcClient(it).insert(resultTableName, table.columns, datas)
                                    }
                                }
                            }

                        }
                    } catch (e: Exception) {
                        logger.error(ExceptionUtils.getStackTrace(e))
                    }
                }
            })
            .name(outlet.name)
            .setParallelism(outlet.parallelism)
    }

    /**
     * ice异步通知
     *
     * @param dataStream flink数据流
     */
    private fun addNotifySideOuputSink(dataStream: DataStream<Row>) {
        if (dataStream is SingleOutputStreamOperator) {
            val sideOutPutDs = dataStream.getSideOutput(LoaderBroadCastFunctor.sideOutput)

            val inputTypeInfo = sideOutPutDs.type as RowTypeInfo
            val tableNameIndex = inputTypeInfo.getFieldIndex("tableName")
            if (tableNameIndex == -1) {
                throw IllegalArgumentException("No tableName field in dataStream")
            }

            val modelIDIndex = inputTypeInfo.getFieldIndex("modelID")
            if (modelIDIndex == -1) {
                throw IllegalArgumentException("No modelID field in dataStream")
            }
            val missionIDIndex = inputTypeInfo.getFieldIndex("missionID")
            if (missionIDIndex == -1) {
                throw IllegalArgumentException("No missionID field in dataStream")
            }

            val tableDataIndex = inputTypeInfo.getFieldIndex("tableData")
            if (tableDataIndex == -1) {
                throw IllegalArgumentException("No tableData field in dataStream")
            }

            val resultTableNameIndex = inputTypeInfo.getFieldIndex("resultTableName")
            if (resultTableNameIndex == -1) {
                throw IllegalArgumentException("No resultTableName field in dataStream")
            }

            val resultDataIndex = inputTypeInfo.getFieldIndex("resultData")
            if (resultDataIndex == -1) {
                throw IllegalArgumentException("No resultData field in dataStream")
            }

            val tableIndex = inputTypeInfo.getFieldIndex("table")
            if (tableIndex == -1) {
                throw IllegalArgumentException("No table field in dataStream")
            }

            val recallDescribeIndex = inputTypeInfo.getFieldIndex("recallDescribe")
            if (resultDataIndex == -1) {
                throw IllegalArgumentException("No recallDescribe field in dataStream")
            }

            val notifyIndex = inputTypeInfo.getFieldIndex("notify")
            if (notifyIndex == -1) {
                throw IllegalArgumentException("No notify field in dataStream")
            }

            sideOutPutDs.addSink(object : RichSinkFunction<Row>() {

                lateinit var iceClient: IceClient

                /**
                 * 初始化ice客户端
                 */
                override fun open(parameters: Configuration?) {
                    logger.info("init ice client")
                    iceClient = IceClient.getInstance()
                }

                private val logger = LoggerFactory.getLogger(LoaderOutletFunctor::class.java)

                override fun invoke(value: Row, context: SinkFunction.Context<*>) {
                    try {
                        val modelID = value.getField(modelIDIndex) as String
                        val tableName = value.getField(tableNameIndex) as String
                        val missionID = value.getField(missionIDIndex) as String
                        val rowData = value.getField(tableDataIndex) as String
                        val resultDataString = value.getField(resultDataIndex) as String
                        val resultData = if (resultDataString.isEmpty()) {
                            // 如果结果数据为空，则返回空的列表
                            listOf()
                        } else {
                            // 否则按照|++|默认的分隔符进行分割
                            resultDataString.split("|++|")
                        }
                        val recallDescribe = value.getField(recallDescribeIndex) as String
                        val resultTableName = value.getField(resultTableNameIndex) as String
                        val table = value.getField(tableIndex) as Table
                        val address = value.getField(notifyIndex) as String
                        val values: MutableMap<String, Any> = mutableMapOf()
                        if (table.columns.size != resultData.size + 6) return
                        values["tableName"] = tableName
                        values["modelID"] = modelID
                        values["missionID"] = missionID
                        values["tableData"] = rowData
                        values["resultTableName"] = resultTableName
                        for (index in resultData.indices) {
                            values[table.columns[index + 5].name] = resultData[index]
                        }
                        values["recallDescribe"] = recallDescribe
                        iceClient.send(address, iceClient.convertToIceMessage(missionID, tableName, values))
                    } catch (e: Exception) {
                        logger.error(ExceptionUtils.getStackTrace(e))
                    }
                }

                /**
                 * 模型停止时关闭ice客户端
                 */
                override fun close() {
                    iceClient.close()
                }
            })
                .name(outlet.name)
                .setParallelism(outlet.parallelism)
        }
    }
}
