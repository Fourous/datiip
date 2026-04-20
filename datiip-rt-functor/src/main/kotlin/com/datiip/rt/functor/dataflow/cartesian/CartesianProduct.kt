package com.datiip.rt.functor.dataflow.cartesian

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.dataflow.statistics.timestamp.ProcessingTime
import com.datiip.rt.metadata.MetaData
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import org.apache.flink.api.common.operators.Keys
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.functions.KeySelector
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator
import org.apache.flink.streaming.api.functions.co.CoProcessFunction
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.util.keys.KeySelectorUtil
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.Arrays
import java.util.concurrent.TimeUnit

/**
 * created by YuKang Hu on 2020/10/14
 */
class CartesianProduct(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    override fun invoke(inputStreams: Map<String, Map<String, FlinkStream<Row>>>, missionStream: DataStream<ObjectNode>): Map<String, FlinkStream<Row>> {
        // 必须是两个输入流
        val depends = runlet.depends
        if (depends.size != 2) {
            throw IllegalArgumentException("cartesianProduct functor must have two depend.")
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
        val modelIDIndex1 = inputTypeInfo1.getFieldIndex("modelID")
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
        // 窗口参数
        val windowSizeValue = (properties["windowSize"] as TextNode?)?.textValue()?.toLong() ?: 10L
        val timeUnitString = (properties["timeUnit"] as TextNode?)?.textValue() ?: "MINUTES"
        val timeUnit = TimeUnit.valueOf(timeUnitString)

        // 将二级Row打平，转换成一级Row，用于where  equalTo得到key
        val secondRowTypes1 = columns1.map { Types.STRING }
        // 生成打平后的Row信息
        val returnTypes1 = RowTypeInfo(
            (listOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, RowTypeInfo(secondRowTypes1.toTypedArray(), columns1.toTypedArray()), Types.STRING) + secondRowTypes1).toTypedArray(),
            (listOf("tableName", "modelID", "missionID", "tableData", "resultTableName", "resultData", "recallDescribe") + columns1).toTypedArray()
        )
        val secondRowTypes2 = columns2.map { Types.STRING }
        val returnTypes2 = RowTypeInfo(
            (listOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, RowTypeInfo(secondRowTypes2.toTypedArray(), columns2.toTypedArray()), Types.STRING) + secondRowTypes2).toTypedArray(),
            (listOf("tableName", "modelID", "missionID", "tableData", "resultTableName", "resultData", "recallDescribe") + columns2).toTypedArray()
        )
        // 关联字段(同一个missionID)的下标
        val indices1: MutableList<Int> = mutableListOf()
        val indices2: MutableList<Int> = mutableListOf()
        indices1.add(returnTypes1.getFieldIndex("missionID"))
        indices2.add(returnTypes2.getFieldIndex("missionID"))
        if (indices1.size != indices2.size || indices1.size <= 0 || indices2.size <= 0) {
            throw IllegalArgumentException("missionID does not exists.")
        }
        //结果表结构
        val newColumns = mutableListOf<String>()
        columns2.forEach {
            val newColumn = it + "1"
            newColumns.add(newColumn)
        }
        val outColumns = (columns1 + newColumns).toTypedArray()
        val types = arrayOfNulls<TypeInformation<String>>(outColumns.size)
        Arrays.fill(types, Types.STRING)
        val dataTypes = RowTypeInfo(types, outColumns)

        val rowTypeInfo = RowTypeInfo(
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

        val thisModelID = modelID
        val runletName = runlet.name
        val functorName = (functor["functor"] as TextNode).textValue()
        val singleSourceDataStream1 = inFlinkStream1.dataStream.connect(missionStream)
            .process(object : CoProcessFunction<Row, ObjectNode, Row>() {
                val log = LoggerFactory.getLogger(CartesianProduct::class.java)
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
                    val tag = TsData(runletName, functorName, "functor--cartesian(M x N):$streamName1 and $streamName2", "", "")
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
                    newRow.setField(4, "cartesian")
                    newRow.setField(5, calculateRow)
                    newRow.setField(6, newRecall)
                    for (i in length until newRow.arity) {
                        newRow.setField(i, calculateRow.getField(i - length))
                    }
                    log.info("missionIDString1:$missionIDString")
                    if (missionIDIndex1 == -1) {
                        out.collect(newRow)
                    } else {
                        // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                        val missionIDs = missionIDString.split(",")
                        for (missionID in missionIDs) {
                            log.info("missionID1:$missionID")
                            newRow.setField(missionIDIndex1, missionID)
                            out.collect(newRow)
                        }
                    }
                }

                override fun processElement2(p0: ObjectNode, p1: Context, p2: Collector<Row>) {
                    //do nothing
                }

            }, returnTypes1)
        val singleOutputStreamOperator1 = ProcessingTime().assignTimestampsAndWatermarks(singleSourceDataStream1)


        val singleSourceDataStream2 = inFlinkStream2.dataStream.flatMap { it: Row, out: Collector<Row> ->
            val log = LoggerFactory.getLogger(CartesianProduct::class.java)
            val streamData = RowTypeInfos.parse(it)
            val tableName = streamData.tableName
            val tableDataString = streamData.tableData
            val missionIDString = streamData.missionID
            val rowModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
            val tableData = RowUtil.fromTableData(tableDataString)
            val resultTableName = streamData.resultTableName
            val resultData = streamData.resultData
            val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData
            val recallDescribe = streamData.recallDescribe
            val tag = TsData(runletName, functorName, "functor--cartesian(M x N):$streamName1 and $streamName2", "", "")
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
            newRow.setField(4, "cartesian")
            newRow.setField(5, calculateRow)
            newRow.setField(6, newRecall)
            for (i in length until newRow.arity) {
                newRow.setField(i, calculateRow.getField(i - length))
            }
            log.info("missionIDString2:$missionIDString")
            if (missionIDIndex2 == -1) {
                out.collect(newRow)
            } else {
                // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                val missionIDs = missionIDString.split(",")
                for (missionID in missionIDs) {
                    log.info("missionID2:$missionID")
                    newRow.setField(missionIDIndex2, missionID)
                    out.collect(newRow)
                }
            }
        }.returns(returnTypes2)

        val singleOutputStreamOperator2 = ProcessingTime().assignTimestampsAndWatermarks(singleSourceDataStream2)

        // 关联
        val keySelector1 = KeySelectorUtil.getSelectorForKeys(Keys.ExpressionKeys(indices1[0], returnTypes1) as Keys<Row>, returnTypes1, singleOutputStreamOperator1.executionConfig) as KeySelector<Row, Tuple>
        val keySelector2 = KeySelectorUtil.getSelectorForKeys(Keys.ExpressionKeys(indices2[0], returnTypes2) as Keys<Row>, returnTypes2, singleOutputStreamOperator2.executionConfig) as KeySelector<Row, Tuple>
        val log = LoggerFactory.getLogger(CartesianProduct::class.java)

        log.info("indices1:$indices1")
        log.info("indices2:$indices2")
        log.info("keySelector1:$keySelector1")
        log.info("keySelector2:$keySelector2")
        val outDataStream = singleOutputStreamOperator1
            .connect(missionStream)
            .process(object : CoProcessFunction<Row, ObjectNode, Row>() {

                override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                    out.collect(value)
                }

                override fun processElement2(message: ObjectNode, ctx: Context, out: Collector<Row>) {
                    // do nothing
                }
            })
            .coGroup(singleOutputStreamOperator2)
            .where(keySelector1)
            .equalTo(keySelector2)
            .window(TumblingProcessingTimeWindows.of(Time.of(windowSizeValue, timeUnit)))
            .apply({ first: Iterable<Row>, second: Iterable<Row>, out: Collector<Row> ->
                val logger = LoggerFactory.getLogger(CartesianProduct::class.java)
                logger.info("first:$first")
                logger.info("second:$second")
                val indices1List = first.map { it.getField(indices1[0]) as String }
                val indices2List = second.map { it.getField(indices2[0]) as String }
                logger.info("indices1List:$indices1List")
                logger.info("indices2List:$indices2List")
                val countMap1 = first.groupBy { it.getField(indices1[0]) as String }.map {
                    it.key to it.value
                }.toMap()
                val countMap2 = second.groupBy { it.getField(indices2[0]) as String }.map {
                    it.key to it.value
                }.toMap()
                countMap1.filter { countMap2.containsKey<String>(it.key) }.forEach { (t, u) ->
                    val list2 = countMap2[t] ?: emptyList()
                    u.map {
                        val tableData1 = it.getField(tableDataIndex1) as String
                        val missionID = it.getField(missionIDIndex1) as String
                        val modelID = if (modelIDIndex1 != -1) it.getField(modelIDIndex1) as String else thisModelID
                        val calculateRow1 = if (resultDataIndex1 != -1) it.getField(resultDataIndex1) as Row else RowUtil.fromTableData(tableData1)
                        val recallDescribe = it.getField(6) as String
                        for (row2 in list2) {
                            val tableData2 = row2.getField(tableDataIndex2) as String
                            val calculateRow2 = if (resultDataIndex2 != -1) row2.getField(resultDataIndex2) as Row else RowUtil.fromTableData(tableData2)
                            val resultData = Row(calculateRow1.arity + calculateRow2.arity)
                            for (i in 0 until calculateRow1.arity) {
                                resultData.setField(i, calculateRow1.getField(i))
                            }
                            for (i in 0 until calculateRow2.arity) {
                                resultData.setField(calculateRow1.arity + i, calculateRow2.getField(i))
                            }
                            val row = Row(7)
                            row.setField(0, "")
                            row.setField(1, modelID)
                            row.setField(2, missionID)
                            row.setField(3, "")
                            row.setField(4, "cartesian")
                            row.setField(5, resultData)
                            row.setField(6, recallDescribe)
                            out.collect(row)
                        }
                    }
                }
            }, rowTypeInfo)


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

        return mapOf("cartesian" to FlinkStream(metadata, outDataStream))
    }
}
