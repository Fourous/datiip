/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.statistics

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.dataflow.statistics.timestamp.EventTime
import com.datiip.rt.functor.dataflow.statistics.timestamp.IngestionTime
import com.datiip.rt.functor.dataflow.statistics.timestamp.ProcessingTime
import com.datiip.rt.functor.dataflow.statistics.window.WindowFactory
import com.datiip.rt.functor.dataflow.statistics.window.WindowTypeEnum
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.BooleanNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import org.apache.flink.api.common.operators.Keys
import org.apache.flink.api.common.operators.Keys.ExpressionKeys
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.functions.KeySelector
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.streaming.api.TimeCharacteristic
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator
import org.apache.flink.streaming.api.functions.co.CoProcessFunction
import org.apache.flink.streaming.util.keys.KeySelectorUtil
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.Arrays
import java.util.concurrent.TimeUnit
import java.util.function.BiConsumer

/**
 * created by Xiao Zeng on 2020/9/1
 */
class Statistics(val modelID: String, val runlet: Runlet) : DataflowFunctor {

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
        // 资源的表结构信息
        val resultDataIndex = inputTypeInfo.getFieldIndex("resultData")
        val columns = if (resultDataIndex == -1) {
            // 是输入算子则使用tableData进行计算，输入算子的streamName是resourceID
            inFlinkStream.metadata.tables.find { it.name == streamName }?.columns?.map { it.name }
                ?: throw IllegalArgumentException("$streamName does not exists.")
        } else {
            // 使用resultData进行计算
            (inputTypeInfo.getTypeAt<Row>(resultDataIndex) as RowTypeInfo).fieldNames.toList()
        }

        val tableNameIndex = inputTypeInfo.getFieldIndex("tableName")
        if (tableNameIndex == -1) {
            throw IllegalArgumentException("No tableName field in dataStream")
        }

        val tableDataIndex = inputTypeInfo.getFieldIndex("tableData")
        if (tableDataIndex == -1) {
            throw IllegalArgumentException("No tableData field in dataStream")
        }
        val missionIDIndex = inputTypeInfo.getFieldIndex("missionID")

        val inDataStream = inFlinkStream.dataStream
        // 处理模型配置信息，即统计规则信息
        val functorConf = runlet.functors[0]
        val properties = functorConf["properties"]
        // 将二级Row打平，转换成一级Row，便于后续的groupBy
        val secondRowTypes = columns.map { Types.STRING }
        // 生成打平后的Row信息
        val returnTypes = RowTypeInfo(
            (listOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, RowTypeInfo(secondRowTypes.toTypedArray(), columns.toTypedArray()), Types.STRING) + secondRowTypes).toTypedArray(),
            (listOf("tableName", "modelID", "missionID", "tableData", "resultTableName", "resultData", "recallDescribe") + columns).toTypedArray()
        )

        val thisModelID = modelID
        val runletName = runlet.name
        val functor = runlet.functors[0]
        val functorName = (functor["functor"] as TextNode).textValue()
        // 过滤出需要进行统计的资源，并对该资源进行打平
        val singleSourceDataStream = inDataStream.connect(missionStream)
            .process(object : CoProcessFunction<Row, ObjectNode, Row>() {

                override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                    val streamData = RowTypeInfos.parse(value)
                    val tableName = streamData.tableName
                    val tableDataString = streamData.tableData
                    val missionIDString = streamData.missionID
                    val rowModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
                    val tableData = RowUtil.fromTableData(tableDataString)
                    val resultTableName = streamData.resultTableName
                    val resultData = streamData.resultData
                    val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData

                    val recallDescribe = streamData.recallDescribe
                    val tag = TsData(runletName, functorName, "statistics", "", "")
                    val tagStr = tag.toString()
                    val newRecall = if (recallDescribe.isBlank()) {
                        tagStr
                    } else {
                        "$recallDescribe###$tagStr"
                    }
                    val length = 7
                    val newRow = Row(7 + calculateRow.arity)
                    newRow.setField(0, tableName)
                    newRow.setField(1, rowModelID)
                    newRow.setField(2, missionIDString)
                    newRow.setField(3, tableDataString)
                    newRow.setField(4, "statistics")
                    newRow.setField(5, calculateRow)
                    newRow.setField(6, newRecall)
                    for (i in length until newRow.arity) {
                        newRow.setField(i, calculateRow.getField(i - length))
                    }
                    if (missionIDIndex == -1) {
                        out.collect(newRow)
                    } else {
                        // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                        val missionIDs = missionIDString.split(",")
                        for (missionID in missionIDs) {
                            newRow.setField(missionIDIndex, missionID)
                            out.collect(newRow)
                        }
                    }
                }

                override fun processElement2(value: ObjectNode, ctx: Context, out: Collector<Row>) {
                    // do nothing
                }
            }, returnTypes)
            .name("FilterSourceAndMap")

        // 处理时间参数，使用[数据时间、读取时间、处理时间]进行流数据的处理
        val timeType = (properties["timeType"] as TextNode?)?.textValue()
        val timeCharacteristic = if (timeType.isNullOrEmpty()) TimeCharacteristic.ProcessingTime else TimeCharacteristic.valueOf(timeType)
        val timestampDataStream = when (timeCharacteristic) {
            TimeCharacteristic.EventTime -> {
                val timeColumn = (properties["timeColumn"] as TextNode).textValue()
                val index = returnTypes.getFieldIndex(timeColumn)
                if (index == -1) {
                    throw IllegalArgumentException("$timeColumn of $streamName does not exists.")
                }
                EventTime(index).assignTimestampsAndWatermarks(singleSourceDataStream)
            }
            TimeCharacteristic.IngestionTime -> IngestionTime().assignTimestampsAndWatermarks(singleSourceDataStream)
            TimeCharacteristic.ProcessingTime -> ProcessingTime().assignTimestampsAndWatermarks(singleSourceDataStream)
        }.name("AssignTimestamps")

        // 分组参数
        val isGroup = (properties["isGroup"] as BooleanNode?)?.booleanValue() ?: true
        // 去重参数
        val distinct = (properties["distinct"] as BooleanNode?)?.booleanValue() ?: false
        // 输出结果字段
        val fieldList = mutableListOf("start_time", "end_time")

        // 窗口参数
        val windowType = (properties["windowType"] as TextNode?)?.textValue()
        val windowTypeEnum = if (windowType.isNullOrEmpty()) WindowTypeEnum.TUMBLING else WindowTypeEnum.valueOf(windowType)
        val windowSizeValue = (properties["windowSize"] as TextNode?)?.textValue()?.toLong() ?: 10L
        val timeUnitString = (properties["timeUnit"] as TextNode?)?.textValue()
        val timeUnit = if (timeUnitString.isNullOrEmpty()) TimeUnit.MINUTES else TimeUnit.valueOf(timeUnitString)
        val windowSize = timeUnit.toMillis(windowSizeValue)
        val groupByList = mutableListOf("missionID")

        if (isGroup) {
            val groupBy = (properties["groupBy"] as TextNode?)?.textValue()?.split(",") ?: emptyList()
            groupByList.addAll(groupBy)
            // 添加分组字段到输出结果中
            fieldList.addAll(groupBy)
        }
        val indices = groupByList.map {
            val index = returnTypes.getFieldIndex(it)
            if (index == -1) {
                throw IllegalArgumentException("the field $it which used to groupBy does not exists.")
            }
            index
        }.toIntArray()

        @Suppress("UNCHECKED_CAST")
        val keySelector = KeySelectorUtil.getSelectorForKeys(ExpressionKeys<Row>(indices, returnTypes) as Keys<Row>, returnTypes, timestampDataStream.executionConfig) as KeySelector<Row, Tuple>
        val keyedStream = timestampDataStream.keyBy(keySelector)

        val functionList = mutableListOf<BiConsumer<MutableIterable<Row>, Row>>()
        // 统计参数集合
        val rules = properties["statisticsRules"] as ArrayNode
        for (i in 0 until rules.size()) {
            val rule = rules[i]
            val statisticColumn = (rule["statisticColumn"] as TextNode).textValue()
            val statisticType = (rule["statisticType"] as TextNode?)?.textValue() ?: StatisticsStrategyEnum.COUNT.name
            val outColumn = (rule["outColumn"] as TextNode?)?.textValue() ?: "${statisticType}_$statisticColumn"
            // 添加输出字段
            fieldList.add(outColumn)
            val fieldIndex = returnTypes.getFieldIndex(statisticColumn)
            if (fieldIndex == -1) {
                throw IllegalArgumentException("the field which used to statistic does not exists.")
            }

            val outIndex = fieldList.indexOf(outColumn)
            val statisticsStrategyEnum = StatisticsStrategyEnum.valueOf(statisticType)
            val statisticRule = StatisticRule(distinct, fieldIndex, outIndex)
            val function = StatisticsStrategyFactory.getStrategy(statisticsStrategyEnum, statisticRule)
            functionList.add(function)
        }

        // 统计结果的RowTypeInfo
        val typeArray = arrayOfNulls<TypeInformation<String>>(fieldList.size)
        Arrays.fill(typeArray, Types.STRING)
        val dataTypes = RowTypeInfo(
            typeArray,
            fieldList.toTypedArray()
        )

        val window = WindowFactory.getWindow(
            windowTypeEnum, modelID,
            windowSize, functionList, properties, timeUnit, timeCharacteristic, fieldList.size
        )
        val windowedStream = window.apply(keyedStream)

        // 结果显示参数
        val showAll = (properties["showAll"] as BooleanNode?)?.booleanValue() ?: true
        val outDataStream = if (!showAll) {
            val valueCompareCount = functionList.size
            val minValue = (properties["minValue"] as TextNode).textValue()
            val maxValue = (properties["maxValue"] as TextNode).textValue()
            windowedStream.filter {
                val logger = LoggerFactory.getLogger("ValueFilter")
                val resultData = it.getField(5) as Row
                logger.info(RowUtil.toTableData(resultData))
                var flag = false
                val fieldCount = resultData.arity
                var index = valueCompareCount + 1
                while (index > 1) {
                    val statisticsValue = resultData.getField(fieldCount - (--index)) as String
                    if (statisticsValue.compareTo(maxValue) <= 0 && statisticsValue.compareTo(minValue) >= 0) {
                        flag = true
                    }
                }
                flag
            }.name("ResultFilter")
        } else {
            windowedStream
        }.returns(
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
        // 此处需要获取当前流是否能够并行，非并行流的并行度大于1将会出现异常
        val nonParallelField = SingleOutputStreamOperator::class.java.getDeclaredField("nonParallel")
        nonParallelField.isAccessible = true
        val nonParallel = nonParallelField.get(outDataStream) as Boolean
        outDataStream.transformation.name = runlet.name
        outDataStream.parallelism = if (nonParallel) {
            1
        } else {
            runlet.parallelism
        }
        return mapOf("statistics" to FlinkStream(inFlinkStream.metadata, outDataStream))
    }
}
