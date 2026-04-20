package com.datiip.rt.functor.dataflow.complement

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.dataflow.statistics.timestamp.ProcessingTime
import com.datiip.rt.metadata.MetaData
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator
import org.apache.flink.streaming.api.functions.co.CoProcessFunction
import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.Arrays
import java.util.concurrent.TimeUnit

/**
 * created by Xiao Zeng on 2020/10/15
 */
class Complement(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    override fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>> {
        // 必须是两个输入流
        val depends = runlet.depends
        if (depends.size != 2) {
            throw IllegalArgumentException("complement functor must have two depend.")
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
        val timeUnitString = (properties["timeUnit"] as TextNode?)?.textValue() ?: "MINUTES"
        val windowSizeValue = (properties["windowSize"] as TextNode?)?.textValue()?.toLong() ?: 10L
        val timeUnit = TimeUnit.valueOf(timeUnitString)
        val windowSize = timeUnit.toMillis(windowSizeValue)

        //关联的字段
        val correlationColumns = properties["conditionColumns"] as ArrayNode
        if (correlationColumns.size() != 2) {
            throw IllegalArgumentException("conditionColumns should have two elements.")
        }
        // 关联字段的下标
        val indices1: MutableList<Int> = mutableListOf()
        val indices2: MutableList<Int> = mutableListOf()
        val streamConfig1 = correlationColumns[0] as ObjectNode
        val streamConfig2 = correlationColumns[1] as ObjectNode
        val targetStream1 = (streamConfig1["stream"] as TextNode).textValue()
        val targetStream2 = (streamConfig2["stream"] as TextNode).textValue()
        if (targetStream1 == targetStream2) {
            val targetColumns1 = (streamConfig1["columns"] as ArrayNode).map { (it as TextNode).textValue() }
            val targetColumns2 = (streamConfig2["columns"] as ArrayNode).map { (it as TextNode).textValue() }
            indices1.addAll(targetColumns1.map { columns1.indexOf(it) })
            indices2.addAll(targetColumns2.map { columns2.indexOf(it) })
            if (indices1.contains(-1) || indices2.contains(-1)) {
                indices1.clear()
                indices2.clear()
                indices1.addAll(targetColumns1.map { columns2.indexOf(it) })
                indices2.addAll(targetColumns2.map { columns1.indexOf(it) })
            }
        } else {
            if (targetStream1 == streamName1) {
                val targetColumns1 = (streamConfig1["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                indices1.addAll(targetColumns1.map { columns1.indexOf(it) })
                val targetColumns2 = (streamConfig2["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                indices2.addAll(targetColumns2.map { columns2.indexOf(it) })
            } else {
                val targetColumns1 = (streamConfig1["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                indices1.addAll(targetColumns1.map { columns2.indexOf(it) })
                val targetColumns2 = (streamConfig2["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                indices2.addAll(targetColumns2.map { columns1.indexOf(it) })
            }
        }
        if (indices1.size != indices2.size || indices1.size == 0 || indices2.size == 0) {
            throw IllegalArgumentException("conditionColumns columns is not matched.")
        }
        if (indices1.contains(-1) || indices2.contains(-1)) {
            throw IllegalArgumentException("correlation columns does not exists.")
        }
        val mainStreamName = (properties["main"] as TextNode?)?.textValue() ?: streamName1

        // 生成结果表结构
        val dataTypes = if (mainStreamName == streamName1) {
            val fieldNames1 = columns1.toTypedArray()
            val types1 = arrayOfNulls<TypeInformation<String>>(fieldNames1.size)
            Arrays.fill(types1, Types.STRING)
            RowTypeInfo(types1, fieldNames1)
        } else {
            val fieldNames2 = columns2.toTypedArray()
            val types2 = arrayOfNulls<TypeInformation<String>>(fieldNames2.size)
            Arrays.fill(types2, Types.STRING)
            RowTypeInfo(types2, fieldNames2)
        }

        val correlationFieldNames = indices1.map { it.toString() }.toTypedArray()
        val correlationTypes = arrayOfNulls<TypeInformation<String>>(correlationFieldNames.size)
        Arrays.fill(correlationTypes, Types.STRING)
        val correlationDataTypes = RowTypeInfo(correlationTypes, correlationFieldNames)

        val tempRowTypeInfo = RowTypeInfo(
            arrayOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, correlationDataTypes, Types.STRING),
            arrayOf("tableName", "modelID", "missionID", "tableData", "resultTableName", "resultData", "correlation", "recallDescribe")
        )
        val rowTypeInfo = RowTypeInfo(
            arrayOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, dataTypes, Types.STRING),
            arrayOf("tableName", "modelID", "missionID", "tableData", "resultTableName", "resultData", "recallDescribe")
        )
        val thisModelID = modelID
        val runletName = runlet.name
        val functorName = (functor["functor"] as TextNode).textValue()
        // 转换成标准的rowTypeInfo
        val singleSourceDataStream1 = inFlinkStream1.dataStream.connect(missionStream)
            .process(object : CoProcessFunction<Row, ObjectNode, Row>() {
                val log = LoggerFactory.getLogger(Complement::class.java)
                override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                    val streamData = RowTypeInfos.parse(value)
                    val tableName = streamData.tableName
                    val rowModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
                    val missionIDStr = streamData.missionID
                    val tableData = streamData.tableData
                    val resultData = streamData.resultData
                    val calculateRow = if (resultDataIndex1 != -1) resultData else RowUtil.fromTableData(tableData)
                    val recallDescribe = streamData.recallDescribe
                    val tag = TsData(runletName, functorName, "functor--complement:$streamName1 and $streamName2", "", "")
                    val tagStr = tag.toString()
                    val newRecall = if (recallDescribe.isBlank()) {
                        tagStr
                    } else {
                        "$recallDescribe###$tagStr"
                    }

                    val correlation = Row(indices1.size)
                    for (i in indices1.indices) {
                        correlation.setField(i, calculateRow.getField(indices1[i]) as String)
                    }
                    val map = Row(8)
                    map.setField(0, tableName)
                    map.setField(1, rowModelID)
                    map.setField(2, missionIDStr)
                    map.setField(3, tableData)
                    map.setField(4, streamName1)
                    map.setField(5, RowUtil.toTableData(calculateRow))
                    map.setField(6, correlation)
                    map.setField(7, newRecall)
                    log.info("missionIDStr1:$missionIDStr")
                    if (missionIDIndex1 == -1) {
                        out.collect(map)
                    } else {
                        // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                        val missionIDs = missionIDStr.split(",")
                        for (missionID in missionIDs) {
                            log.info("missionID1:$missionID")
                            map.setField(missionIDIndex1, missionID)
                            out.collect(map)
                        }
                    }
                }

                override fun processElement2(value: ObjectNode, ctx: Context, out: Collector<Row>) {
                    // do nothing
                }
            }, tempRowTypeInfo)
        val logger1 = LoggerFactory.getLogger("testIndex")
        val singleSourceDataStream2 = inFlinkStream2.dataStream.flatMap { it: Row, out: Collector<Row> ->
            val streamData = RowTypeInfos.parse(it)
            val tableName = streamData.tableName
            val rowModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
            val missionIDStr = streamData.missionID
            val tableData = streamData.tableData
            val resultData = streamData.resultData
            val calculateRow = if (resultDataIndex2 != -1) resultData else RowUtil.fromTableData(tableData)
            val recallDescribe = streamData.recallDescribe
            val tag = TsData(runletName, functorName, "functor--complement:$streamName1 and $streamName2", "", "")
            val tagStr = tag.toString()
            val newRecall = if (recallDescribe.isBlank()) {
                tagStr
            } else {
                "$recallDescribe###$tagStr"
            }

            val correlation = Row(indices2.size)
            for (i in indices2.indices) {
                correlation.setField(i, calculateRow.getField(indices2[i]) as String)
            }
            val map = Row(8)
            map.setField(0, tableName)
            map.setField(1, rowModelID)
            map.setField(2, missionIDStr)
            map.setField(3, tableData)
            map.setField(4, streamName2)
            map.setField(5, RowUtil.toTableData(calculateRow))
            map.setField(6, correlation)
            map.setField(7, newRecall)
            logger1.info("missionIDStr2:$missionIDStr")
            if (missionIDIndex2 == -1) {
                out.collect(map)
            } else {
                // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                val missionIDs = missionIDStr.split(",")
                for (missionID in missionIDs) {
                    logger1.info("missionID2:$missionID")
                    logger1.info("missionIDIndex2:$missionIDIndex2")
                    map.setField(missionIDIndex2, missionID)
                    out.collect(map)
                }
            }
        }.returns(tempRowTypeInfo)
        // 提取时间，用于窗口时间的触发
        val singleOutputStreamOperator1 = ProcessingTime().assignTimestampsAndWatermarks(singleSourceDataStream1)
        val singleOutputStreamOperator2 = ProcessingTime().assignTimestampsAndWatermarks(singleSourceDataStream2)

        val outDataStream = singleOutputStreamOperator1
            .union(singleOutputStreamOperator2)
            .keyBy("missionID")
            .timeWindowAll(Time.milliseconds(windowSize))
            .process(object : ProcessAllWindowFunction<Row, Row, TimeWindow>() {

                private val logger = LoggerFactory.getLogger("ProcessAllWindowFunction")

                override fun process(ctx: Context, iterator: MutableIterable<Row>, out: Collector<Row>) {
                    logger.info("iterator:$iterator")
                    val groupBy = iterator.groupBy { it.getField(4) as String }
                    val stream1 = groupBy[streamName1] ?: emptyList()
                    val stream2 = groupBy[streamName2] ?: emptyList()
                    val (mainStreamList, otherStreamList) = if (mainStreamName == streamName1) stream1 to stream2 else stream2 to stream1
                    val correlationData = otherStreamList.map { it.getField(6) as Row }
                    val intArray = intArrayOf(0, 1, 2, 3, 4, 5, 6)
                    mainStreamList.filter { !correlationData.contains(it.getField(6) as Row) }
                        .forEach {
                            val project = Row.project(it, intArray)
                            project.setField(4, "complement")
                            project.setField(5, RowUtil.fromTableData(it.getField(5) as String))
                            project.setField(6, it.getField(7) as String)
                            logger.info(project.toString())
                            logger.info(rowTypeInfo.toString())
                            out.collect(project)
                        }
                }
            })
            .returns(rowTypeInfo)

        // 此处需要获取当前流是否能够并行，非并行流的并行度大于1将会出现异常
        val nonParallelField = SingleOutputStreamOperator::class.java.getDeclaredField("nonParallel")
        nonParallelField.isAccessible = true
        val nonParallel = nonParallelField.get(outDataStream) as Boolean
        outDataStream.transformation.name = runlet.name
        outDataStream.transformation.parallelism = if (nonParallel) {
            1
        } else {
            runlet.parallelism
        }
        return mapOf("complement" to FlinkStream(metadata, outDataStream))
    }

}

