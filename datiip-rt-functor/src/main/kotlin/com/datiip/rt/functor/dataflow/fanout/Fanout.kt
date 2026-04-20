package com.datiip.rt.functor.dataflow.fanout

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.node.ArrayNode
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
 * created by YuKang Hu on 2020/9/16
 */
class Fanout(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    override fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>> {
        // 只能接收一个输入流
        val depends = runlet.depends
        if (depends.size > 1) {
            throw IllegalArgumentException("Fanout functor can only have one depend.")
        }
        val (dataflowName, streamName) = depends[0]
        val inFlinkStream = inputStreams[dataflowName]?.get(streamName)
            ?: throw IllegalArgumentException("Input stream not found")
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
        val fanoutField = (properties["fanoutField"] as TextNode).textValue()
        val splitter = (properties["splitter"] as TextNode).textValue()
        val splitCount = (properties["splitCount"] as TextNode).textValue().toInt()
        val retain = (properties["retain"] as BooleanNode?)?.booleanValue() ?: true
        val sortSuffix = ('a'..'z').toList()
        if (splitCount > sortSuffix.size) throw IllegalArgumentException("split count is greater than ${sortSuffix.size}.")
        val propertiesOutColumns = (properties["outColumns"] as ArrayNode?)?.map { (it as TextNode).textValue() }
        val outColumns = if (propertiesOutColumns.isNullOrEmpty()) {
            List(splitCount) {
                "fanout_${fanoutField}_${sortSuffix[it]}"
            }
        } else {
            propertiesOutColumns
        }
        val fanoutIndex = columns.indexOf(fanoutField)
        if (fanoutIndex == -1) {
            throw IllegalArgumentException("field is not exist in $streamName")
        }
        val columns1 = mutableListOf<String>()
        columns1.addAll(columns)
        columns1.remove(fanoutField)
        val indices = columns1.map { columns.indexOf(it) }

        //true保留 false不保留
        val outAllColumns = mutableListOf<String>()
        if (retain) {
            outAllColumns.addAll(columns)
        } else {
            outAllColumns.addAll(columns1)
        }
        outAllColumns.addAll(outColumns)
        val resultColumns = outAllColumns.toTypedArray()
        val types = arrayOfNulls<TypeInformation<String>>(resultColumns.size)
        Arrays.fill(types, Types.STRING)
        val dataTypes = RowTypeInfo(
            types,
            resultColumns
        )

        val thisModelID = modelID
        val runletName = runlet.name
        val functorName = (functor["functor"] as TextNode).textValue()
        val outDataStream = inFlinkStream.dataStream
            .connect(missionStream)
            .process(object : CoProcessFunction<Row, ObjectNode, Row>() {
                override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                    val tableName = value.getField(tableNameIndex) as String
                    val rowModelID = if (modelIDIndex != -1) value.getField(modelIDIndex) as String else thisModelID
                    val missionID = if (missionIDIndex != -1) value.getField(missionIDIndex) as String else ""
                    val tableData = value.getField(tableDataIndex) as String
                    val calculateRow = if (resultDataIndex != -1) value.getField(resultDataIndex) as Row else RowUtil.fromTableData(tableData)
                    val streamData = RowTypeInfos.parse(value)
                    val recallDescribe = streamData.recallDescribe
                    val tag = TsData(runletName, functorName, "split one field to many fields", "", "")
                    val tagStr = tag.toString()
                    val newRecall = if (recallDescribe.isBlank()) {
                        tagStr
                    } else {
                        "$recallDescribe###$tagStr"
                    }

                    val resultData = Row(outAllColumns.size)
                    if (retain) {
                        for (i in columns.indices) {
                            resultData.setField(i, calculateRow.getField(i))
                        }
                    } else {
                        for ((index, indexValue) in indices.withIndex()) {
                            resultData.setField(index, calculateRow.getField(indexValue))
                        }
                    }
                    val split = (calculateRow.getField(fanoutIndex) as String).split(splitter)
                    val fanoutNum = outColumns.size
                    if (split.size < fanoutNum) {
                        for (i in split.indices) {
                            resultData.setField(outAllColumns.size - fanoutNum + i, split[i])
                        }
                        val len = fanoutNum - split.size
                        for (i in 0 until len) {
                            resultData.setField(outAllColumns.size - len + i, "")
                        }
                    } else {
                        for (i in 0 until fanoutNum) {
                            resultData.setField(outAllColumns.size - fanoutNum + i, split[i])
                        }
                    }

                    val row = Row(7)
                    row.setField(0, tableName)
                    row.setField(1, rowModelID)
                    row.setField(2, missionID)
                    row.setField(3, tableData)
                    row.setField(4, "fanout")
                    row.setField(5, resultData)
                    row.setField(6, newRecall)
                    out.collect(row)
                }

                override fun processElement2(p0: ObjectNode, p1: Context, p2: Collector<Row>) {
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

        return mapOf("fanout" to FlinkStream(inFlinkStream.metadata, outDataStream))
    }
}

