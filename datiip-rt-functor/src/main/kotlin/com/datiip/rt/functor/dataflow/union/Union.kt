package com.datiip.rt.functor.dataflow.union

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.dataflow.filter.FilterCondition
import com.datiip.rt.metadata.MetaData
import com.datiip.rt.metadata.Table
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.BooleanNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.api.common.state.MapStateDescriptor
import org.apache.flink.api.common.typeinfo.BasicTypeInfo
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction
import org.apache.flink.streaming.api.functions.co.CoProcessFunction
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction
import org.apache.flink.streaming.api.transformations.StreamTransformation
import org.apache.flink.streaming.api.transformations.UnionTransformation
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.ArrayList
import java.util.Arrays
import java.util.concurrent.TimeUnit

/**
 * created by Xiao Zeng on 2020/10/9
 */
class Union(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    override fun invoke(inputStreams: Map<String, Map<String, FlinkStream<Row>>>, missionStream: DataStream<ObjectNode>): Map<String, FlinkStream<Row>> {
        // 必须是两个输入流
        val depends = runlet.depends
        if (depends.size != 2) {
            throw IllegalArgumentException("union functor must have two depend.")
        }
        // 流1的相关信息
        val (dataflowName1, streamName1) = depends[0]
        val inFlinkStream1 = inputStreams[dataflowName1]?.get(streamName1)
            ?: throw IllegalArgumentException("Input stream not found")
        val inputTypeInfo1 = inFlinkStream1.dataStream.type as RowTypeInfo
        // 不包含resultData一定是输入算子，如果是输入算子则使用tableData进行计算，否则使用resultData进行计算
        val resultDataIndex1 = inputTypeInfo1.getFieldIndex("resultData")
        val columns1 = if (resultDataIndex1 == -1) {
            // 是输入算子则使用tableData进行计算，输入算子的streamName是resourceID
            inFlinkStream1.metadata.tables.find { it.name == streamName1 }?.columns?.map { it.name }
                ?: throw IllegalArgumentException("$streamName1 does not exists.")
        } else {
            // 使用resultData进行计算
            (inputTypeInfo1.getTypeAt<Row>(resultDataIndex1) as RowTypeInfo).fieldNames.toList()
        }
        val tableNameIndex1 = inputTypeInfo1.getFieldIndex("tableName")
        if (tableNameIndex1 == -1) {
            throw IllegalArgumentException("No tableName field in dataStream")
        }
        val tableDataIndex1 = inputTypeInfo1.getFieldIndex("tableData")
        if (tableDataIndex1 == -1) {
            throw IllegalArgumentException("No tableData field in dataStream")
        }
        val missionIDIndex1 = inputTypeInfo1.getFieldIndex("missionID")

        // 流2的相关信息
        val (dataflowName2, streamName2) = depends[1]
        val inFlinkStream2 = inputStreams[dataflowName2]?.get(streamName2)
            ?: throw IllegalArgumentException("Input stream not found")
        val inputTypeInfo2 = inFlinkStream2.dataStream.type as RowTypeInfo
        val resultDataIndex2 = inputTypeInfo2.getFieldIndex("resultData")
        val columns2 = if (resultDataIndex2 == -1) {
            // 是输入算子则使用tableData进行计算，输入算子的streamName是resourceID
            inFlinkStream2.metadata.tables.find { it.name == streamName2 }?.columns?.map { it.name }
                ?: throw IllegalArgumentException("$streamName2 does not exists.")
        } else {
            // 使用resultData进行计算
            (inputTypeInfo2.getTypeAt<Row>(resultDataIndex2) as RowTypeInfo).fieldNames.toList()
        }
        val tableNameIndex2 = inputTypeInfo2.getFieldIndex("tableName")
        if (tableNameIndex2 == -1) {
            throw IllegalArgumentException("No tableName field in dataStream")
        }
        val tableDataIndex2 = inputTypeInfo2.getFieldIndex("tableData")
        if (tableDataIndex2 == -1) {
            throw IllegalArgumentException("No tableData field in dataStream")
        }
        val missionIDIndex2 = inputTypeInfo2.getFieldIndex("missionID")

        val metadata = MetaData(inFlinkStream1.metadata.tables + inFlinkStream2.metadata.tables)

        val functor = runlet.functors[0]
        val properties = functor["properties"]
        val distinct = (properties["distinct"] as BooleanNode?)?.booleanValue() ?: true
        val timeUnitString = (properties["timeUnit"] as TextNode?)?.textValue() ?: "MINUTES"
        val windowSizeValue = (properties["windowSize"] as TextNode?)?.textValue()?.toLong() ?: 10L
        val timeUnit = TimeUnit.valueOf(timeUnitString)
        val windowSize = timeUnit.toMillis(windowSizeValue)
        //字段是否合并
        val merge = (properties["merge"] as BooleanNode?)?.booleanValue() ?: false
        //当merge为true时，选关联字段
        val mergeOutColumns = mutableListOf<String>()
        // 关联字段的下标
        val indices1: MutableList<Int> = mutableListOf()
        val indices2: MutableList<Int> = mutableListOf()
        if(merge){
            val correlationColumns = properties["conditionColumns"] as ArrayNode
            if (correlationColumns.size() != 2) {
                throw IllegalArgumentException("conditionColumns should have two elements.")
            }
            val streamConfig1 = correlationColumns[0] as ObjectNode
            val streamConfig2 = correlationColumns[1] as ObjectNode
            val stream1 = (streamConfig1["stream"] as TextNode?)?.textValue() ?: streamName1
            val stream2 = (streamConfig2["stream"] as TextNode?)?.textValue() ?: streamName2
            if (stream1 == stream2) {
                val targetColumns1 = (streamConfig1["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                val targetColumns2 = (streamConfig2["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                indices1.addAll(targetColumns1.map { columns1.indexOf(it) })
                indices2.addAll(targetColumns2.map { columns2.indexOf(it) })
                if (indices1.contains(-1) || indices2.contains(-1)) {
                    throw IllegalArgumentException("$stream1 does not exists fields $targetColumns1.")
                }
                mergeOutColumns.addAll(targetColumns1)
            } else {
                if (stream1 == streamName1) {
                    val targetColumns1 = (streamConfig1["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                    indices1.addAll(targetColumns1.map { columns1.indexOf(it) })
                    val targetColumns2 = (streamConfig2["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                    indices2.addAll(targetColumns2.map { columns2.indexOf(it) })
                    if (indices1.contains(-1) || indices2.contains(-1)) {
                        throw IllegalArgumentException("$stream1 does not exists fields $targetColumns1.")
                    }
                    mergeOutColumns.addAll(targetColumns1)
                } else {
                    val targetColumns1 = (streamConfig1["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                    indices1.addAll(targetColumns1.map { columns2.indexOf(it) })
                    val targetColumns2 = (streamConfig2["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                    indices2.addAll(targetColumns2.map { columns1.indexOf(it) })
                    if (indices1.contains(-1) || indices2.contains(-1)) {
                        throw IllegalArgumentException("$stream1 does not exists fields $targetColumns1.")
                    }
                    mergeOutColumns.addAll(targetColumns1)
                }
            }
            if (indices1.size != indices2.size || indices1.size <= 0 || indices2.size <= 0) {
                throw IllegalArgumentException("conditionColumns columns is not matched.")
            }
            if (indices1.contains(-1) || indices2.contains(-1)) {
                throw IllegalArgumentException("correlation columns does not exists.")
            }
        }


        // 计算结果表的结构
        // key：原始数据所在的位置下标，value：该数据在结果表中的下标位置
        val mappingIndex2 = mutableListOf<Pair<Int, Int>>()
        // 相同的字段列表，仅用于去重
        val commonColumns = mutableListOf<String>()
        // 第二类数据去除与第一类重复的字段之后剩余的字段列表
        val otherColumns = mutableListOf<String>()
        var cursor = columns1.size
        for (i in columns2.indices) {
            val column = columns2[i]
            val firstIndex = columns1.indexOfFirst { it.equals(column, true) }
            val index = if (firstIndex != -1) {
                // 结果表中已存在该字段，则将第二类数据该字段的值映射到结果表的指定位置
                commonColumns.add(column)
                firstIndex
            } else {
                // 如果不存在，则向后添加该字段
                otherColumns.add(column)
                cursor++
            }
            mappingIndex2.add(i to index)
        }
        // 生成结果表结构
        val outColumns = if(merge){
            mergeOutColumns.toTypedArray()
        }else{
            (columns1 + otherColumns).toTypedArray()
        }
        val types = arrayOfNulls<TypeInformation<String>>(outColumns.size)
        Arrays.fill(types, Types.STRING)
        val dataTypes = RowTypeInfo(
            types,
            outColumns
        )

        val thisModelID = modelID
        val runletName = runlet.name
        val functorName = (functor["functor"] as TextNode).textValue()
        val outDataStream =if(merge){
            inFlinkStream1.dataStream
                .connect(missionStream)
                .process(object : CoProcessFunction<Row, ObjectNode, Row>() {

                    override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                        val streamData = RowTypeInfos.parse(value)
                        val tableName = streamData.tableName
                        val tableDataString = streamData.tableData
                        val rowModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
                        val missionIDString = streamData.missionID
                        val tableData = RowUtil.fromTableData(tableDataString)
                        val resultTableName = streamData.resultTableName
                        val resultData = streamData.resultData
                        val recallDescribe = streamData.recallDescribe
                        val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData
                        val tag = TsData(runletName, functorName, "functor--union--merge:$streamName1 and $streamName2", "", "")
                        val tagStr = tag.toString()
                        val newRecall = if (recallDescribe.isBlank()) {
                            tagStr
                        } else {
                            "$recallDescribe###$tagStr"
                        }
                        val result = Row(outColumns.size)
                        for(i in indices1.indices){
                            result.setField(i,calculateRow.getField(indices1[i]))
                        }
                        val row = Row(7)
                        row.setField(0, tableName)
                        row.setField(1, rowModelID)
                        row.setField(2, missionIDString)
                        row.setField(3, tableDataString)
                        row.setField(4, "union")
                        row.setField(5, result)
                        row.setField(6,newRecall)
                        if (missionIDIndex1 == -1) {
                            out.collect(row)
                        } else {
                            // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                            val missionIDs = missionIDString.split(",")
                            for (missionID in missionIDs) {
                                row.setField(missionIDIndex1, missionID)
                                out.collect(row)
                            }
                        }
                    }

                    override fun processElement2(message: ObjectNode, ctx: Context, out: Collector<Row>) {
                        // do nothing
                    }
                })
                .connect(inFlinkStream2.dataStream)
                .process(object : CoProcessFunction<Row, Row, Row>() {

                    override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                        out.collect(value)
                    }

                    override fun processElement2(value: Row, ctx: Context, out: Collector<Row>) {
                        val streamData = RowTypeInfos.parse(value)
                        val tableName = streamData.tableName
                        val tableDataString = streamData.tableData
                        val rowModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
                        val missionIDString = streamData.missionID
                        val tableData = RowUtil.fromTableData(tableDataString)
                        val resultTableName = streamData.resultTableName
                        val resultData = streamData.resultData
                        val recallDescribe = streamData.recallDescribe
                        val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData
                        val tag = TsData(runletName, functorName, "functor--union--merge:$streamName1 and $streamName2", "", "")
                        val tagStr = tag.toString()
                        val newRecall = if (recallDescribe.isBlank()) {
                            tagStr
                        } else {
                            "$recallDescribe###$tagStr"
                        }
                        val result = Row(outColumns.size)
                        for(i in indices2.indices){
                            result.setField(i,calculateRow.getField(indices2[i]))
                        }
                        val row = Row(7)
                        row.setField(0, tableName)
                        row.setField(1, rowModelID)
                        row.setField(2, missionIDString)
                        row.setField(3, tableDataString)
                        row.setField(4, "union")
                        row.setField(5, result)
                        row.setField(6,newRecall)
                        if (missionIDIndex2 == -1) {
                            out.collect(row)
                        } else {
                            // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                            val missionIDs = missionIDString.split(",")
                            for (missionID in missionIDs) {
                                row.setField(missionIDIndex2, missionID)
                                out.collect(row)
                            }
                        }
                    }
                }, RowTypeInfo(
                    arrayOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, dataTypes, Types.STRING),
                    arrayOf("tableName", "modelID", "missionID", "tableData", "resultTableName", "resultData", "recallDescribe")
                ))
                .keyBy("missionID")
                .timeWindow(Time.milliseconds(windowSize))
                .process(object : ProcessWindowFunction<Row, Row, Tuple, TimeWindow>() {

                    override fun process(key: Tuple, ctx: Context, iterator: MutableIterable<Row>, out: Collector<Row>) {
                        if(distinct){
                            val groupBy = iterator.groupBy { it.getField(5) as Row }
                            //去重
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
        }else{
            inFlinkStream1.dataStream
                .connect(missionStream)
                .process(object : CoProcessFunction<Row, ObjectNode, Row>() {

                    override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                        val streamData = RowTypeInfos.parse(value)
                        val tableName = streamData.tableName
                        val tableDataString = streamData.tableData
                        val rowModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
                        val missionIDString = streamData.missionID
                        val tableData = RowUtil.fromTableData(tableDataString)
                        val resultTableName = streamData.resultTableName
                        val resultData = streamData.resultData
                        val recallDescribe = streamData.recallDescribe
                        val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData
                        val tag = TsData(runletName, functorName, "functor--union--merge:$streamName1 and $streamName2", "", "")
                        val tagStr = tag.toString()
                        val result = RowUtil.newSize(calculateRow, outColumns.size)
                        val newRecall = if (recallDescribe.isBlank()) {
                            tagStr
                        } else {
                            "$recallDescribe###$tagStr"
                        }
                        val row = Row(7)
                        row.setField(0, tableName)
                        row.setField(1, rowModelID)
                        row.setField(2, missionIDString)
                        row.setField(3, tableDataString)
                        row.setField(4, "union")
                        row.setField(5, result)
                        row.setField(6,newRecall)
                        if (missionIDIndex1 == -1) {
                            out.collect(row)
                        } else {
                            // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                            val missionIDs = missionIDString.split(",")
                            for (missionID in missionIDs) {
                                row.setField(missionIDIndex1, missionID)
                                out.collect(row)
                            }
                        }
                    }

                    override fun processElement2(message: ObjectNode, ctx: Context, out: Collector<Row>) {
                        // do nothing
                    }
                })
                .connect(inFlinkStream2.dataStream)
                .process(object : CoProcessFunction<Row, Row, Row>() {

                    override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                        out.collect(value)
                    }

                    override fun processElement2(value: Row, ctx: Context, out: Collector<Row>) {
                        val streamData = RowTypeInfos.parse(value)
                        val tableName = streamData.tableName
                        val tableDataString = streamData.tableData
                        val rowModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
                        val missionIDString = streamData.missionID
                        val tableData = RowUtil.fromTableData(tableDataString)
                        val resultTableName = streamData.resultTableName
                        val resultData = streamData.resultData
                        val recallDescribe = streamData.recallDescribe
                        val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData
                        val tag = TsData(runletName, functorName, "functor--union--merge:$streamName1 and $streamName2", "", "")
                        val tagStr = tag.toString()
                        val newRecall = if (recallDescribe.isBlank()) {
                            tagStr
                        } else {
                            "$recallDescribe###$tagStr"
                        }
                        val result = Row(outColumns.size)
                        for (mapping in mappingIndex2) {
                            result.setField(mapping.second, calculateRow.getField(mapping.first))
                        }
                        val row = Row(7)
                        row.setField(0, tableName)
                        row.setField(1, rowModelID)
                        row.setField(2, missionIDString)
                        row.setField(3, tableDataString)
                        row.setField(4, "union")
                        row.setField(5, result)
                        row.setField(6,newRecall)
                        if (missionIDIndex2 == -1) {
                            out.collect(row)
                        } else {
                            // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                            val missionIDs = missionIDString.split(",")
                            for (missionID in missionIDs) {
                                row.setField(missionIDIndex2, missionID)
                                out.collect(row)
                            }
                        }
                    }
                }, RowTypeInfo(
                    arrayOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, dataTypes, Types.STRING),
                    arrayOf("tableName", "modelID", "missionID", "tableData", "resultTableName", "resultData", "recallDescribe")
                ))
                .keyBy("missionID")
                .timeWindow(Time.milliseconds(windowSize))
                .process(object : ProcessWindowFunction<Row, Row, Tuple, TimeWindow>() {

                    override fun process(key: Tuple, ctx: Context, iterator: MutableIterable<Row>, out: Collector<Row>) {
                        val resultSet = mutableListOf<Row>()
                        for (row in iterator.iterator()) {
                            // 如果
                            //  1、不去重
                            //  2、去重，但结果列表中不包含该数据
                            // 则将其添加到结果列表中
                            if (!distinct || !resultSet.contains(row)) {
                                resultSet.add(row)
                            }
                        }
                        for (row in resultSet) {
                            out.collect(row)
                        }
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
        }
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
        return mapOf("union" to FlinkStream(metadata, outDataStream))
    }

}
