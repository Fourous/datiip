package com.datiip.rt.functor.dataflow.substring

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.node.BooleanNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.CoProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import java.util.Arrays

/**
 * created by Xiao Zeng on 2020/9/11
 */
class Substring(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    override fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>> {
        // 只能接收一个输入流
        val depends = runlet.depends
        if (depends.size > 1) {
            throw IllegalArgumentException("Substring functor can only have one depend.")
        }

        val (dataflowName, streamName) = depends[0]
        val inFlinkStream = inputStreams[dataflowName]?.get(streamName)
            ?: throw IllegalArgumentException("Input stream not found")

        val inputTypeInfo = inFlinkStream.dataStream.type as RowTypeInfo
        val tableNameIndex = inputTypeInfo.getFieldIndex("tableName")
        if (tableNameIndex == -1) {
            throw IllegalArgumentException("No tableName field in dataStream")
        }
        val resultDataIndex = inputTypeInfo.getFieldIndex("resultData")
        val columns = if (resultDataIndex == -1) {
            // 是输入算子则使用tableData进行计算，输入算子的streamName是resourceID
            inFlinkStream.metadata.tables.find { it.name == streamName }?.columns?.map { it.name }
                ?: throw IllegalArgumentException("$streamName does not exists.")
        } else {
            // 使用resultData进行计算
            (inputTypeInfo.getTypeAt<Row>(resultDataIndex) as RowTypeInfo).fieldNames.toList()
        }

        val inDataStream = inFlinkStream.dataStream
        // 处理模型配置信息，即统计规则信息
        val functorConf = runlet.functors[0]
        val properties = functorConf["properties"]
        // 不包含resultData一定是输入算子，如果是输入算子则使用tableData进行计算，否则使用resultData进行计算
        val column = (properties["column"] as TextNode).textValue()
        val keepOrigin = (properties["keepOrigin"] as BooleanNode?)?.booleanValue() ?: true
        val targetColumn = (properties["targetColumn"] as TextNode?)?.textValue() ?: "${column}_cutout"
        val type = (properties["type"] as TextNode?)?.textValue()
        val start = (properties["start"] as TextNode?)?.textValue()?.toInt()
        val end = (properties["end"] as TextNode?)?.textValue()?.toInt()
        val substringRule = (properties["substringRule"] as TextNode?)?.textValue() ?: ReplaceRuleEnum.ALL.name
        val targetString = (properties["targetString"] as TextNode?)?.textValue()
        val year = (properties["year"] as BooleanNode?)?.booleanValue() ?: false
        val month = (properties["month"] as BooleanNode?)?.booleanValue() ?: false
        val day = (properties["day"] as BooleanNode?)?.booleanValue() ?: false
        val hour = (properties["hour"] as BooleanNode?)?.booleanValue() ?: false
        val minute = (properties["minute"] as BooleanNode?)?.booleanValue() ?: false
        val second = (properties["second"] as BooleanNode?)?.booleanValue() ?: false
        val propertiesEntity = SubstringProperties(column, keepOrigin, targetColumn, type, start, end, substringRule, targetString, year, month, day, hour, minute, second)

        val columnIndex = columns.indexOf(column)
        if (columnIndex == -1) {
            throw IllegalArgumentException("No $column field in $streamName")
        }
        val originColumns = columns.toMutableList()
        originColumns.add(targetColumn)
        if (!keepOrigin) {
            originColumns.removeAt(columnIndex)
        }
        val outColumns = originColumns.toTypedArray()
        val types = arrayOfNulls<TypeInformation<String>>(outColumns.size)
        Arrays.fill(types, Types.STRING)
        val dataTypes = RowTypeInfo(
            types,
            outColumns
        )
        val thisModelID = modelID
        val runletName = runlet.name
        val functor = runlet.functors[0]
        val functorName = (functor["functor"] as TextNode).textValue()
        val substringTypeEnum = if (type.isNullOrEmpty()) SubstringTypeEnum.POSITION else SubstringTypeEnum.valueOf(type)
        val substringStrategy = SubstringFactory.getSubstringStrategy(substringTypeEnum, columnIndex, propertiesEntity)
        // 过滤掉其他数据源的数据
        val outputStream = inDataStream
            .connect(missionStream)
            .process(object : CoProcessFunction<Row, ObjectNode, Row>() {
                override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                    val streamData = RowTypeInfos.parse(value)
                    val tableName = streamData.tableName
                    val dataModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
                    val missionID = streamData.missionID
                    val tableDataString = streamData.tableData
                    val tableData = RowUtil.fromTableData(tableDataString)
                    val resultTableName = streamData.resultTableName
                    val resultData = streamData.resultData

                    val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData

                    val recallDescribe = streamData.recallDescribe
                    val tag = TsData(runletName, functorName, "substring", "", "")
                    val tagStr = tag.toString()
                    val newRecall = if (recallDescribe.isBlank()) {
                        tagStr
                    } else {
                        "$recallDescribe###$tagStr"
                    }

                    // 执行substring策略
                    val newResultData = substringStrategy.apply(calculateRow)

                    val transformed = Row(7)
                    transformed.setField(0, tableName)
                    transformed.setField(1, dataModelID)
                    transformed.setField(2, missionID)
                    transformed.setField(3, tableDataString)
                    transformed.setField(4, "substring")
                    transformed.setField(5, newResultData)
                    transformed.setField(6, newRecall)
                    out.collect(transformed)
                }

                override fun processElement2(json: ObjectNode, ctx: Context, out: Collector<Row>) {
                    // do nothing
                }
            })
            .returns(RowTypeInfo(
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
            ))

        outputStream.transformation.name = runlet.name
        outputStream.parallelism = runlet.parallelism
        return mapOf("substring" to FlinkStream(inFlinkStream.metadata, outputStream))
    }
}
