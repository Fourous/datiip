/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.state

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.streaming.api.functions.co.CoProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector

/**
 * created by Xiao Zeng on 2020/9/1
 */
class State(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    override fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>> {
        // 只能接收一个输入流
        val depends = runlet.depends
        if (depends.size > 1) {
            throw IllegalArgumentException("Statistics functor can only have one depend.")
        }

        val (dataflowName, streamName) = depends[0]
        val inFlinkStream = inputStreams[dataflowName]?.get(streamName)
            ?: throw IllegalArgumentException("Input stream not found")
        val inputTypeInfo = inFlinkStream.dataStream.type as RowTypeInfo
        // 资源的计算结果信息
        val resultDataIndex = inputTypeInfo.getFieldIndex("resultData")
        val columns = if (resultDataIndex == -1) {
            // 是输入算子则使用tableData进行计算，输入算子的streamName是resourceID
            inFlinkStream.metadata.tables.find { it.name == streamName }?.columns?.map { it.name }
                ?: throw IllegalArgumentException("$streamName does not exists.")
        } else {
            // 使用resultData进行计算
            (inputTypeInfo.getTypeAt<Row>(resultDataIndex) as RowTypeInfo).fieldNames.toList()
        }

        // 获取functor的配置，dataflow的runlet只有一个dataflow的算子，所以直接取第一个functor的配置即可。
        val functorConfig = runlet.getDataFlowFunctor()
        // 获取构建模型时的默认静默时间间隔
        val type = (functorConfig.properties["type"] as String?)
        val key = (functorConfig.properties["key"] as String?)
        @Suppress("UNCHECKED_CAST")
        val cacheColumns = (functorConfig.properties["column"] as List<String>)
        val valueIndexList = cacheColumns.map {
            val index = columns.indexOf(it)
            if (index == -1) {
                throw IllegalArgumentException("$it does not exist in $streamName")
            }
            index
        }
        val keyIndex = if (key.isNullOrEmpty()) {
            -1
        } else {
            val indexOf = columns.indexOf(key)
            if (indexOf == -1) {
                throw IllegalArgumentException("key $key does not exist in $streamName")
            }
            indexOf
        }

        val stateEnum = if (type.isNullOrEmpty()) StateEnum.VALUE else StateEnum.valueOf(type)
        val stateStrategy = StateStrategyFactory.getStrategy(stateEnum, functorConfig.properties, valueIndexList, modelID, keyIndex)
        val dataTypes = when (stateEnum) {
            StateEnum.VALUE -> RowTypeInfo(
                arrayOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING),
                arrayOf("valueKey", "lastValue", "currentValue", "lastTimeStamp", "currentTimeStamp")
            )
            StateEnum.COLLECTION -> RowTypeInfo(
                arrayOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING),
                arrayOf("startTime", "endTime", "collectionKey", "valueCollection", "lastTimeStamp")
            )
        }

        val thisModelID = modelID
        val runletName = runlet.name
        val functor = runlet.functors[0]
        val functorName = (functor["functor"] as TextNode).textValue()
        // 解析策略，并输出状态数据
        val singleSourceDataStream = inFlinkStream.dataStream.connect(missionStream)
            .process(object : CoProcessFunction<Row, ObjectNode, Row>() {

                override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                    // 获取数据信息
                    val streamData = RowTypeInfos.parse(value)
                    val tableName = streamData.tableName
                    val modelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
                    val missionID = streamData.missionID
                    val tableDataString = streamData.tableData
                    val resultTableName = streamData.resultTableName
                    val resultData = streamData.resultData
                    val recallDescribe = streamData.recallDescribe
                    val tag = TsData(runletName, functorName, "state", "", "")
                    val tagStr = tag.toString()
                    val newRecall = if (recallDescribe.isBlank()) {
                        tagStr
                    } else {
                        "$recallDescribe###$tagStr"
                    }

                    val result = Row(7)
                    result.setField(0, tableName)
                    result.setField(1, modelID)
                    result.setField(2, missionID)
                    result.setField(3, tableDataString)
                    result.setField(4, resultTableName)
                    result.setField(5, resultData)
                    result.setField(6, newRecall)
                    out.collect(result)
                }

                override fun processElement2(value: ObjectNode, ctx: Context, out: Collector<Row>) {
                    // do nothing
                }
            }, RowTypeInfo(
                arrayOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, TypeInformation.of(Row::class.java), Types.STRING),
                arrayOf("tableName", "modelID", "missionID", "tableData", "resultTableName", "resultData", "recallDescribe")
            ))
            .keyBy("missionID")
            .process(object : KeyedProcessFunction<Tuple, Row, Row>() {

                override fun open(parameters: Configuration) {
                    stateStrategy.init(runtimeContext)
                }

                override fun processElement(value: Row, ctx: Context, out: Collector<Row>) {
                    stateStrategy.handle(value, ctx, out)
                }

                override fun onTimer(timestamp: Long, ctx: OnTimerContext, out: Collector<Row>) {
                    stateStrategy.timeOut(timestamp, ctx, out)
                }
            })
            .returns(
                RowTypeInfo(
                    arrayOf(
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        dataTypes,
                        Types.STRING
                    ),
                    arrayOf(
                        "tableName",
                        "modelID",
                        "missionID",
                        "tableData",
                        "resultTableName",
                        "resultData",
                        "recallDescribe"
                    )
                )
            )

        return mapOf("state" to FlinkStream(inFlinkStream.metadata, singleSourceDataStream))
    }
}
