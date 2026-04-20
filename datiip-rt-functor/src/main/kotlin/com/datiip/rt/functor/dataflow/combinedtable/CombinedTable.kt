package com.datiip.rt.functor.dataflow.combinedtable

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
 * created by YuKang Hu on 2020/10/19
 */
class CombinedTable (val modelID: String, val runlet: Runlet) : DataflowFunctor {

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
        val modelIDIndex2 = inputTypeInfo2.getFieldIndex("modelID")
        val missionIDIndex2 = inputTypeInfo2.getFieldIndex("missionID")

        val metadata = MetaData(inFlinkStream1.metadata.tables + inFlinkStream2.metadata.tables)

        val functor = runlet.functors[0]
        val properties = functor["properties"]
        // 窗口参数
        val windowSizeValue = (properties["windowSize"] as TextNode?)?.textValue()?.toLong() ?: 10L
        val timeUnitString = (properties["timeUnit"] as TextNode?)?.textValue() ?: "MINUTES"
        val timeUnit = TimeUnit.valueOf(timeUnitString)
        //join方式
        val joinType = (properties["joinType"] as TextNode?)?.textValue() ?: "innerJoin"
        //指定主集合
        val mainStreamName = (properties["mainIter"] as TextNode?)?.textValue() ?: streamName1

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
        //关联的字段
        val correlationColumns = properties["conditionColumns"] as ArrayNode
        if (correlationColumns.size() != 2) {
            throw IllegalArgumentException("conditionColumns should have two elements.")
        }
        // 关联字段的下标
        val indices1: MutableList<Int> = mutableListOf()
        val indices2: MutableList<Int> = mutableListOf()
        indices1.add(returnTypes1.getFieldIndex("missionID"))
        indices2.add(returnTypes2.getFieldIndex("missionID"))
        val streamConfig1 = correlationColumns[0] as ObjectNode
        val streamConfig2 = correlationColumns[1] as ObjectNode
        val stream1 = (streamConfig1["stream"] as TextNode).textValue()
        val stream2 = (streamConfig2["stream"] as TextNode).textValue()
        if (stream1 == stream2) {
            val targetColumns1 = (streamConfig1["columns"] as ArrayNode).map { (it as TextNode).textValue() }
            val targetColumns2 = (streamConfig2["columns"] as ArrayNode).map { (it as TextNode).textValue() }
            indices1.addAll(targetColumns1.map { returnTypes1.getFieldIndex(it) })
            indices2.addAll(targetColumns2.map { returnTypes2.getFieldIndex(it) })
            if (indices1.contains(-1) || indices2.contains(-1)) {
                indices1.clear()
                indices2.clear()
                indices1.addAll(targetColumns1.map { returnTypes2.getFieldIndex(it) })
                indices2.addAll(targetColumns2.map { returnTypes1.getFieldIndex(it) })
            }
        } else {
            if (stream1 == streamName1) {
                val targetColumns1 = (streamConfig1["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                indices1.addAll(targetColumns1.map { returnTypes1.getFieldIndex(it) })
                val targetColumns2 = (streamConfig2["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                indices2.addAll(targetColumns2.map { returnTypes2.getFieldIndex(it) })
            } else {
                val targetColumns1 = (streamConfig1["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                indices1.addAll(targetColumns1.map { returnTypes2.getFieldIndex(it) })
                val targetColumns2 = (streamConfig2["columns"] as ArrayNode).map { (it as TextNode).textValue() }
                indices2.addAll(targetColumns2.map { returnTypes1.getFieldIndex(it) })
            }
        }
        if (indices1.size != indices2.size || indices1.size <=1 || indices2.size <=1) {
            throw IllegalArgumentException("conditionColumns columns is not matched.")
        }
        if (indices1.contains(-1) || indices2.contains(-1)) {
            throw IllegalArgumentException("correlation columns does not exists.")
        }

        //结果表结构
        val newColumns = mutableListOf<String>()
        columns2.forEach {
            val newColumn = it + "1"
            newColumns.add(newColumn)
        }
        val outColumns = if(mainStreamName == streamName1){
            (columns1 + newColumns).toTypedArray()
        }else{
            (newColumns + columns1).toTypedArray()
        }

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
                val log = LoggerFactory.getLogger(CombinedTable::class.java)
                override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                    val streamData = RowTypeInfos.parse(value)
                    val tableData = streamData.tableData
                    val tableRow = RowUtil.fromTableData(tableData)
                    val resultTableName = streamData.resultTableName
                    val resultData = streamData.resultData
                    val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableRow
                    val missionIDString = streamData.missionID
                    val tableName = streamData.tableName
                    val rowModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
                    val tableDataString = streamData.tableData
                    val recallDescribe = streamData.recallDescribe
                    val tag = TsData(runletName, functorName, "functor--combinedTable:$streamName1 and $streamName2", "", "")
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
                    newRow.setField(4, "combinedTable")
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
            val logger = LoggerFactory.getLogger(CombinedTable::class.java)
            val streamData = RowTypeInfos.parse(it)
            val tableData = streamData.tableData
            val tableRow = RowUtil.fromTableData(tableData)
            val resultTableName = streamData.resultTableName
            val resultData = streamData.resultData
            val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableRow
            val missionIDString = streamData.missionID
            val tableName = streamData.tableName
            val rowModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
            val tableDataString = streamData.tableData
            val recallDescribe = streamData.recallDescribe
            val tag = TsData(runletName, functorName, "functor--combinedTable:$streamName1 and $streamName2", "", "")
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
            newRow.setField(4, "combinedTable")
            newRow.setField(5, calculateRow)
            newRow.setField(6, newRecall)
            for (i in length until newRow.arity) {
                newRow.setField(i, calculateRow.getField(i - length))
            }
            logger.info("missionIDString2:$missionIDString")
            if (missionIDIndex2 == -1) {
                out.collect(newRow)
            } else {
                // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                val missionIDs = missionIDString.split(",")
                for (missionID in missionIDs) {
                    logger.info("missionID2:$missionID")
                    newRow.setField(missionIDIndex2, missionID)
                    out.collect(newRow)
                }
            }
        }.returns(returnTypes2)

        val singleOutputStreamOperator2 = ProcessingTime().assignTimestampsAndWatermarks(singleSourceDataStream2)

        // 关联
        val keySelector1 = KeySelectorUtil.getSelectorForKeys(Keys.ExpressionKeys(indices1.toIntArray(), returnTypes1) as Keys<Row>, returnTypes1, singleOutputStreamOperator1.executionConfig) as KeySelector<Row, Tuple>
        val keySelector2 = KeySelectorUtil.getSelectorForKeys(Keys.ExpressionKeys(indices2.toIntArray(), returnTypes2) as Keys<Row>, returnTypes2, singleOutputStreamOperator2.executionConfig) as KeySelector<Row, Tuple>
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
                val logger = LoggerFactory.getLogger(CombinedTable::class.java)
                logger.info("first:$first")
                logger.info("second:$second")
                val countMap1 = first.groupBy { it.getField(indices1[1]) as String }.map {
                    it.key to it.value
                }.toMap()
                val countMap2 = second.groupBy { it.getField(indices2[1]) as String }.map {
                    it.key to it.value
                }.toMap()
                if(mainStreamName == streamName1){
                    when (joinType) {
                        "innerJoin" -> {
                            countMap1.filter { countMap2.containsKey<String>(it.key) }.forEach { (t, u) ->
                                val list2 = countMap2[t] ?: emptyList()
                                u.map {
                                    val tableData1 = it.getField(tableDataIndex1) as String
                                    val modelID = it.getField(modelIDIndex1) as String
                                    val missionID = it.getField(missionIDIndex1) as String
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
                                        row.setField(4, "combinedTable")
                                        row.setField(5, resultData)
                                        row.setField(6, recallDescribe)
                                        out.collect(row)
                                    }
                                }
                            }

                        }
                        "leftJoin" -> {
                            countMap1.map {
                                val list1 = it.value
                                val list2 = countMap2[it.key] ?: emptyList()
                                list1.map { it1 ->
                                    var noElements = true
                                    val tableData1 = it1.getField(tableDataIndex1) as String
                                    val modelID = it1.getField(modelIDIndex1) as String
                                    val missionID = it1.getField(missionIDIndex1) as String
                                    val calculateRow1 = if (resultDataIndex1 != -1) it1.getField(resultDataIndex1) as Row else RowUtil.fromTableData(tableData1)
                                    val recallDescribe = it1.getField(6) as String
                                    for (row2 in list2) {
                                        noElements = false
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
                                        row.setField(4, "combinedTable")
                                        row.setField(5, resultData)
                                        row.setField(6, recallDescribe)
                                        out.collect(row)
                                    }
                                    if (noElements) {
                                        val resultData = Row(calculateRow1.arity + columns2.size)
                                        for (i in 0 until calculateRow1.arity) {
                                            resultData.setField(i, calculateRow1.getField(i))
                                        }
                                        for (i in columns2.indices) {
                                            resultData.setField(calculateRow1.arity + i, "")
                                        }
                                        val row = Row(7)
                                        row.setField(0, "")
                                        row.setField(1, modelID)
                                        row.setField(2, missionID)
                                        row.setField(3, "")
                                        row.setField(4, "combinedTable")
                                        row.setField(5, resultData)
                                        row.setField(6, recallDescribe)
                                        out.collect(row)
                                    }
                                }
                            }
                        }
                        "rightJoin" -> {
                            countMap2.map {
                                val list2 = it.value
                                val list1 = countMap1[it.key] ?: emptyList()
                                list2.map { it2->
                                    var noElements = true
                                    val tableData2 = it2.getField(tableDataIndex2) as String
                                    val modelID = it2.getField(modelIDIndex2) as String
                                    val missionID = it2.getField(missionIDIndex2) as String
                                    val calculateRow2 = if (resultDataIndex2 != -1) it2.getField(resultDataIndex2) as Row else RowUtil.fromTableData(tableData2)
                                    val recallDescribe = it2.getField(6) as String
                                    for (row1 in list1) {
                                        noElements = false
                                        val tableData1 = row1.getField(tableDataIndex1) as String
                                        val calculateRow1 = if (resultDataIndex1 != -1) row1.getField(resultDataIndex1) as Row else RowUtil.fromTableData(tableData1)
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
                                        row.setField(4, "combinedTable")
                                        row.setField(5, resultData)
                                        row.setField(6, recallDescribe)
                                        out.collect(row)
                                    }
                                    if (noElements) {
                                        val resultData = Row(columns1.size + calculateRow2.arity)
                                        for (i in columns1.indices) {
                                            resultData.setField(i, "")
                                        }
                                        for (i in 0 until calculateRow2.arity) {
                                            resultData.setField(columns1.size + i, calculateRow2.getField(i))
                                        }
                                        val row = Row(7)
                                        row.setField(0, "")
                                        row.setField(1, modelID)
                                        row.setField(2, missionID)
                                        row.setField(3, "")
                                        row.setField(4, "combinedTable")
                                        row.setField(5, resultData)
                                        row.setField(6, recallDescribe)
                                        out.collect(row)
                                    }
                                }
                            }

                        }
                        else -> {
                            throw IllegalArgumentException("joinType just is innerJoin or leftJoin or rightJoin.")
                        }
                    }
                }else{
                    when (joinType) {
                        "innerJoin" -> {
                            countMap2.filter { countMap1.containsKey<String>(it.key) }.forEach { (t, u) ->
                                val list1 = countMap1[t] ?: emptyList()
                                u.map {
                                    val tableData2 = it.getField(tableDataIndex2) as String
                                    val modelID = it.getField(modelIDIndex2) as String
                                    val missionID = it.getField(missionIDIndex2) as String
                                    val calculateRow2 = if (resultDataIndex2 != -1) it.getField(resultDataIndex2) as Row else RowUtil.fromTableData(tableData2)
                                    val recallDescribe = it.getField(6) as String
                                    for (row1 in list1) {
                                        val tableData1 = row1.getField(tableDataIndex1) as String
                                        val calculateRow1 = if (resultDataIndex1 != -1) row1.getField(resultDataIndex1) as Row else RowUtil.fromTableData(tableData1)
                                        val resultData = Row(calculateRow2.arity + calculateRow1.arity)
                                        for (i in 0 until calculateRow2.arity) {
                                            resultData.setField(i, calculateRow2.getField(i))
                                        }
                                        for (i in 0 until calculateRow1.arity) {
                                            resultData.setField(calculateRow2.arity + i, calculateRow1.getField(i))
                                        }
                                        val row = Row(7)
                                        row.setField(0, "")
                                        row.setField(1, modelID)
                                        row.setField(2, missionID)
                                        row.setField(3, "")
                                        row.setField(4, "combinedTable")
                                        row.setField(5, resultData)
                                        row.setField(6, recallDescribe)
                                        out.collect(row)
                                    }
                                }
                            }
                        }
                        "leftJoin" -> {
                            countMap2.map {
                                val list2 = it.value
                                val list1 = countMap1[it.key] ?: emptyList()
                                list2.map { it3->
                                    var noElements = true
                                    val tableData2 = it3.getField(tableDataIndex2) as String
                                    val modelID = it3.getField(modelIDIndex2) as String
                                    val missionID = it3.getField(missionIDIndex2) as String
                                    val calculateRow2 = if (resultDataIndex2 != -1) it3.getField(resultDataIndex2) as Row else RowUtil.fromTableData(tableData2)
                                    val recallDescribe = it3.getField(6) as String
                                    for (row1 in list1) {
                                        noElements = false
                                        val tableData1 = row1.getField(tableDataIndex1) as String
                                        val calculateRow1 = if (resultDataIndex1 != -1) row1.getField(resultDataIndex1) as Row else RowUtil.fromTableData(tableData1)
                                        val resultData = Row(calculateRow2.arity + calculateRow1.arity)
                                        for (i in 0 until calculateRow2.arity) {
                                            resultData.setField(i, calculateRow2.getField(i))
                                        }
                                        for (i in 0 until calculateRow1.arity) {
                                            resultData.setField(calculateRow2.arity + i, calculateRow1.getField(i))
                                        }
                                        val row = Row(7)
                                        row.setField(0, "")
                                        row.setField(1, modelID)
                                        row.setField(2, missionID)
                                        row.setField(3, "")
                                        row.setField(4, "combinedTable")
                                        row.setField(5, resultData)
                                        row.setField(6, recallDescribe)
                                        out.collect(row)
                                    }
                                    if (noElements) {
                                        val resultData = Row(calculateRow2.arity + columns1.size)
                                        for (i in 0 until calculateRow2.arity) {
                                            resultData.setField(i, calculateRow2.getField(i))
                                        }
                                        for (i in columns1.indices) {
                                            resultData.setField(calculateRow2.arity + i, "")
                                        }
                                        val row = Row(7)
                                        row.setField(0, "")
                                        row.setField(1, modelID)
                                        row.setField(2, missionID)
                                        row.setField(3, "")
                                        row.setField(4, "combinedTable")
                                        row.setField(5, resultData)
                                        row.setField(6, recallDescribe)
                                        out.collect(row)
                                    }
                                }
                            }

                        }
                        "rightJoin" -> {
                            countMap1.map {
                                val list1 = it.value
                                val list2 = countMap2[it.key] ?: emptyList()
                                list1.map { it4->
                                    var noElements = true
                                    val tableData1 = it4.getField(tableDataIndex1) as String
                                    val modelID = it4.getField(modelIDIndex1) as String
                                    val missionID = it4.getField(missionIDIndex1) as String
                                    val calculateRow1 = if (resultDataIndex1 != -1) it4.getField(resultDataIndex1) as Row else RowUtil.fromTableData(tableData1)
                                    val recallDescribe = it4.getField(6) as String
                                    for (row2 in list2) {
                                        noElements = false
                                        val tableData2 = row2.getField(tableDataIndex2) as String
                                        val calculateRow2 = if (resultDataIndex2 != -1) row2.getField(resultDataIndex2) as Row else RowUtil.fromTableData(tableData2)
                                        val resultData = Row(calculateRow2.arity + calculateRow1.arity)
                                        for (i in 0 until calculateRow2.arity) {
                                            resultData.setField(i, calculateRow2.getField(i))
                                        }
                                        for (i in 0 until calculateRow1.arity) {
                                            resultData.setField(calculateRow2.arity + i, calculateRow1.getField(i))
                                        }
                                        val row = Row(7)
                                        row.setField(0, "")
                                        row.setField(1, modelID)
                                        row.setField(2, missionID)
                                        row.setField(3, "")
                                        row.setField(4, "combinedTable")
                                        row.setField(5, resultData)
                                        row.setField(6, recallDescribe)
                                        out.collect(row)
                                    }
                                    if (noElements) {
                                        val resultData = Row(columns2.size + calculateRow1.arity)
                                        for (i in columns2.indices) {
                                            resultData.setField(i, "")
                                        }
                                        for (i in 0 until calculateRow1.arity) {
                                            resultData.setField(columns2.size + i, calculateRow1.getField(i))
                                        }
                                        val row = Row(7)
                                        row.setField(0, "")
                                        row.setField(1, modelID)
                                        row.setField(2, missionID)
                                        row.setField(3, "")
                                        row.setField(4, "combinedTable")
                                        row.setField(5, resultData)
                                        row.setField(6, recallDescribe)
                                        out.collect(row)
                                    }
                                }
                            }

                        }
                        else -> {
                            throw IllegalArgumentException("joinType just is innerJoin or leftJoin or rightJoin.")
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

        return mapOf("combinedTable" to FlinkStream(metadata, outDataStream))
    }
}
