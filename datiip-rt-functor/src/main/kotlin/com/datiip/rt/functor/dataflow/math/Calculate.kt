/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.math

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.CoProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.Arrays

/**
 * created by Xiao Zeng on 2020/9/21
 */
class Calculate(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    override fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>> {
        // 只能接收一个输入流
        val depends = runlet.depends
        if (depends.size > 1) {
            throw IllegalArgumentException("Calculate functor can only have one depend.")
        }
        // 获取输入流
        val (dataflowName, streamName) = depends[0]
        val inFlinkStream = inputStreams[dataflowName]?.get(streamName)
            ?: throw IllegalArgumentException("Input stream not found")
        // 获取前置输入的rowTypeInfo
        val inputTypeInfo = inFlinkStream.dataStream.type as RowTypeInfo
        // 不包含resultData一定是输入算子，如果是输入算子则使用tableData进行计算，否则使用resultData进行计算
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

        val modelIDIndex = inputTypeInfo.getFieldIndex("modelID")
        val missionIDIndex = inputTypeInfo.getFieldIndex("missionID")

        val functor = runlet.functors[0]
        val properties = functor["properties"]
        //手动输入的表达式 或选择column和type拼接成的表达式
        val expressionString = (properties["calculate"] as TextNode).textValue()
        val expression = Expression.of(expressionString, columns)
        //结果字段
        val outColumn = (properties["outColumn"] as TextNode?)?.textValue() ?: "calculate_result"
        val outType = (properties["outType"] as TextNode?)?.textValue()
        val outTypeEnum = if (outType.isNullOrEmpty()) OutTypeEnum.NUMBER else OutTypeEnum.valueOf(outType)
        //返回结果类型：数值number 日期date 自定义时间格式dateConverter
        val timeFormat = (properties["timeFormat"] as TextNode?)?.textValue() ?: "YYYY"
        val transformer = ResultTransformerFactory.get(outTypeEnum, timeFormat)
        val outColumns = columns.toTypedArray() + outColumn
        val types = arrayOfNulls<TypeInformation<String>>(outColumns.size)
        Arrays.fill(types, Types.STRING)
        val dataTypes = RowTypeInfo(
            types,
            outColumns
        )

        val thisModelID = modelID
        val runletName = runlet.name
        val functorName = (functor["functor"] as TextNode).textValue()
        val outDataStream = inFlinkStream.dataStream
            .connect(missionStream)
            .process(object : CoProcessFunction<Row, ObjectNode, Row>() {

                private val logger = LoggerFactory.getLogger(Calculate::class.java)

                override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                    val tableName = value.getField(tableNameIndex) as String

                    val tableDataString = value.getField(tableDataIndex) as String
                    val rowModelID = if (modelIDIndex != -1) value.getField(modelIDIndex) as String else thisModelID
                    val missionID = if (missionIDIndex != -1) value.getField(missionIDIndex) as String else ""
                    val streamData = RowTypeInfos.parse(value)
                    val recallDescribe = streamData.recallDescribe
                    val tag = TsData(runletName, functorName, "math calculate:$expressionString", "", "")
                    val tagStr = tag.toString()
                    val newRecall = if (recallDescribe.isBlank()) {
                        tagStr
                    } else {
                        "$recallDescribe###$tagStr"
                    }

                    val resultTableName = "calculate"
                    val calculateRow = if (resultDataIndex != -1) {
                        value.getField(resultDataIndex) as Row
                    } else {
                        RowUtil.fromTableData(tableDataString)
                    }
                    // 计算结果值
                    val result = expression.get(calculateRow)
                    logger.info(result)
                    val transform = transformer.transform(result)
                    val length = calculateRow.arity
                    val resultData = Row(length + 1)
                    for (i in 0 until length) {
                        resultData.setField(i, calculateRow.getField(i))
                    }
                    resultData.setField(length, transform)

                    val row = Row(7)
                    row.setField(0, tableName)
                    row.setField(1, rowModelID)
                    row.setField(2, missionID)
                    row.setField(3, tableDataString)
                    row.setField(4, resultTableName)
                    row.setField(5, resultData)
                    row.setField(6, newRecall)
                    out.collect(row)
                }

                override fun processElement2(message: ObjectNode, ctx: Context, out: Collector<Row>) {
                    // do nothing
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

        outDataStream.transformation.name = runlet.name
        outDataStream.parallelism = runlet.parallelism

        return mapOf("calculate" to FlinkStream(inFlinkStream.metadata, outDataStream))
    }
}
