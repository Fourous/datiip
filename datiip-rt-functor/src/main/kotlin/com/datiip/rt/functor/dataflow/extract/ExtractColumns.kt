/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.extract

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
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.CoProcessFunction
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import java.util.concurrent.TimeUnit

/**
 * created by YuKang Hu on 2020/9/2
 */
class ExtractColumns(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    override fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>> {
        // 只能接收一个输入流
        val depends = runlet.depends
        if (depends.size > 1) {
            throw IllegalArgumentException("ExtractColumns functor can only have one depend.")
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
        //从资源选取的提取字段
        val inColumns = (properties["columns"] as ArrayNode).map { (it as TextNode).textValue() }
        //结果集是否去重,默认true
        val distinct = (properties["distinct"] as BooleanNode?)?.booleanValue() ?: true
        //输出字段是否合并,默认false
        val merge = (properties["merge"] as BooleanNode?)?.booleanValue() ?: false
        //窗口的时间类型及参数
        val timeUnitString = (properties["timeUnit"] as TextNode?)?.textValue() ?: "MINUTES"
        val windowSizeValue = (properties["windowSize"] as TextNode?)?.textValue()?.toLong() ?: 10L
        val timeUnit = TimeUnit.valueOf(timeUnitString)

        val inColumnIndices = inColumns.map { columns.indexOf(it) }
        if (inColumnIndices.contains(-1)){
            throw IllegalArgumentException("$inColumns does exists in resource: $streamName")
        }
        val outColumns = mutableListOf<String>()
        if(merge){
            //输出字段，merge为true-->string重命名字段  false-->list<String>原字段输出
            val outColumn = (properties["outColumns"] as TextNode).textValue()
            outColumns.add(outColumn)
        }else{
            outColumns.addAll(inColumns)
        }
        val outColumnsArray = outColumns.toTypedArray()
        val types = outColumnsArray.map {
            Types.STRING
        }.toTypedArray()

        val dataType = RowTypeInfo(
            types,
            outColumnsArray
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
                    val missionIDStr = if (missionIDIndex != -1) value.getField(missionIDIndex) as String else ""
                    val tableData = value.getField(tableDataIndex) as String
                    val calculateRow = if (resultDataIndex != -1) value.getField(resultDataIndex) as Row else RowUtil.fromTableData(tableData)
                    val streamData = RowTypeInfos.parse(value)
                    val recallDescribe = streamData.recallDescribe
                    val tag = TsData(runletName, functorName, "extract field from inColumns", "", "")
                    val tagStr = tag.toString()
                    val newRecall = if (recallDescribe.isBlank()) {
                        tagStr
                    } else {
                        "$recallDescribe###$tagStr"
                    }
                    val resultData = Row(outColumns.size)
                    if (merge) {
                        val outString = inColumnIndices.joinToString("|++|") { calculateRow.getField(it) as String }
                        resultData.setField(0,outString)
                    }
                    else {
                        for (i in outColumns.indices){
                            resultData.setField(i,calculateRow.getField(inColumnIndices[i]))
                        }
                    }

                    val row = Row(7)
                    row.setField(0, tableName)
                    row.setField(1, rowModelID)
                    row.setField(2, missionIDStr)
                    row.setField(3, tableData)
                    row.setField(4, "extractColumns")
                    row.setField(5, resultData)
                    row.setField(6, newRecall)
                    if (missionIDIndex == -1) {
                        out.collect(row)
                    } else {
                        // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                        val missionIDs = missionIDStr.split(",")
                        for (missionID in missionIDs) {
                            row.setField(missionIDIndex, missionID)
                            out.collect(row)
                        }
                    }
                }

                override fun processElement2(message: ObjectNode, ctx: Context, out: Collector<Row>) {
                    // do nothing
                }
            },RowTypeInfo(
                arrayOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, dataType,Types.STRING),
                arrayOf("tableName", "modelID", "missionID", "tableData", "resultTableName", "resultData", "recallDescribe")
            ))
            .keyBy("missionID")
            .window(TumblingProcessingTimeWindows.of(Time.of(windowSizeValue, timeUnit)))
            .apply ({ _: Tuple, _: TimeWindow, iterator: MutableIterable<Row>, out: Collector<Row> ->
                //val resultSet = mutableSetOf<Row>()
                if(distinct){
                    val groupBy = iterator.groupBy { it.getField(5) as Row }
                    /*for (row in iterator.iterator()) {
                        //去重，结果列表中不包含该数据
                        if (!resultSet.contains(row)) {
                            resultSet.add(row)
                        }
                    }
                    for (row in resultSet) {
                        out.collect(row)
                    }*/
                    groupBy.forEach { (_, u) ->
                        val row = u[0]
                        out.collect(row)
                    }
                }else{
                    for (row in iterator.iterator()) {
                        //不去重，结果原样输出
                        out.collect(row)
                    }
                }

            },RowTypeInfo(
                arrayOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, dataType,Types.STRING),
                arrayOf("tableName", "modelID", "missionID", "tableData", "resultTableName", "resultData","recallDescribe")
            ))

        outDataStream.transformation.name = runlet.name
        outDataStream.parallelism = runlet.parallelism

        return mapOf("extractColumns" to FlinkStream(inFlinkStream.metadata, outDataStream))
    }
}
