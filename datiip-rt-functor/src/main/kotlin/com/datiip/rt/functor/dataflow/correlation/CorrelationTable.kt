package com.datiip.rt.functor.dataflow.correlation

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.dataflow.diversion.Criteria
import com.datiip.rt.functor.dataflow.diversion.CriteriaType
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
import org.apache.flink.streaming.api.functions.co.CoProcessFunction
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.util.keys.KeySelectorUtil
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.*
import java.util.concurrent.TimeUnit

/**
 * created by YuKang Hu on 2020/9/10
 */
class CorrelationTable(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    override fun invoke(inputStreams: Map<String, Map<String, FlinkStream<Row>>>, missionStream: DataStream<ObjectNode>): Map<String, FlinkStream<Row>> {
        // 关联查询需要两个输入流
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

        // 将二级Row打平，转换成一级Row，用于where  equalTo得到key
        val secondRowTypes1 = columns1.map { Types.STRING }
        // 生成打平后的Row信息
        val returnTypes1 =if(inputTypeInfo1.arity == 7){
            RowTypeInfo(
                (inputTypeInfo1.fieldTypes.toMutableList() + secondRowTypes1).toTypedArray(),
                (inputTypeInfo1.fieldNames.toMutableList() + columns1).toTypedArray()
            )
        } else{
            RowTypeInfo(
                (inputTypeInfo1.fieldTypes.toMutableList() + Types.STRING + secondRowTypes1).toTypedArray(),
                (inputTypeInfo1.fieldNames.toMutableList() + "recallDescribe" + columns1).toTypedArray()
            )
        }
        val secondRowTypes2 = columns2.map { Types.STRING }
        val returnTypes2 = if(inputTypeInfo2.arity == 7){
            RowTypeInfo(
                (inputTypeInfo2.fieldTypes.toMutableList() + secondRowTypes2).toTypedArray(),
                (inputTypeInfo2.fieldNames.toMutableList() + columns2).toTypedArray()
            )
        }else{
            RowTypeInfo(
                (inputTypeInfo2.fieldTypes.toMutableList() + Types.STRING + secondRowTypes2).toTypedArray(),
                (inputTypeInfo2.fieldNames.toMutableList() + "recallDescribe" + columns2).toTypedArray()
            )
        }
        val recallDescribeIndex1 = returnTypes1.getFieldIndex("recallDescribe")
        val recallDescribeIndex2 = returnTypes2.getFieldIndex("recallDescribe")
        val functor = runlet.functors[0]
        val properties = functor["properties"]
        // 窗口参数
        val windowSizeValue = (properties["windowSize"] as TextNode?)?.textValue()?.toLong() ?: 10L
        val timeUnitString = (properties["timeUnit"] as TextNode?)?.textValue() ?: "MINUTES"
        val timeUnit = TimeUnit.valueOf(timeUnitString)
        //指定主集合,按条件关联后输出主集合的数据
        val mainStreamName = (properties["main"] as TextNode?)?.textValue() ?: streamName1
        val tableNameIndex: Int
        val modelIDIndex: Int
        val missionIDIndex: Int
        val tableDataIndex: Int
        val resultDataIndex: Int
        val recallDescribeIndex: Int
        if (mainStreamName == streamName1) {
            tableNameIndex = tableNameIndex1
            modelIDIndex = modelIDIndex1
            missionIDIndex = missionIDIndex1
            tableDataIndex = tableDataIndex1
            resultDataIndex = resultDataIndex1
            recallDescribeIndex = recallDescribeIndex1
        } else {
            tableNameIndex = tableNameIndex2
            modelIDIndex = modelIDIndex2
            missionIDIndex = missionIDIndex2
            tableDataIndex = tableDataIndex2
            resultDataIndex = resultDataIndex2
            recallDescribeIndex = recallDescribeIndex2
        }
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
        if (indices1.size != indices2.size || indices1.size <= 1 || indices2.size <= 1) {
            throw IllegalArgumentException("conditionColumns columns is not matched.")
        }
        if (indices1.contains(-1) || indices2.contains(-1)) {
            throw IllegalArgumentException("correlation columns does not exists.")
        }
        //过滤条件
        val rules = properties["rules"] as ArrayNode
        val criteria = if (mainStreamName == streamName1) {
            Criteria.parse(columns1, CriteriaType.OR, rules)
        } else {
            Criteria.parse(columns2, CriteriaType.OR, rules)
        }


        val dataTypes = if (mainStreamName == streamName1) {
            val columns = columns1.toTypedArray()
            val types = arrayOfNulls<TypeInformation<String>>(columns.size)
            Arrays.fill(types, Types.STRING)
            RowTypeInfo(types, columns)
        } else {
            val columns = columns2.toTypedArray()
            val types = arrayOfNulls<TypeInformation<String>>(columns.size)
            Arrays.fill(types, Types.STRING)
            RowTypeInfo(types, columns)
        }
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
        val logger1 = LoggerFactory.getLogger("inFlinkStream")
        val thisModelID = modelID
        val runletName = runlet.name
        val functorName = (functor["functor"] as TextNode).textValue()
        val singleSourceDataStream1 = inFlinkStream1.dataStream.connect(missionStream)
            .process(object : CoProcessFunction<Row, ObjectNode, Row>() {
                val log = LoggerFactory.getLogger(CorrelationTable::class.java)
                override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                    val streamData = RowTypeInfos.parse(value)
                    val tableDataString = streamData.tableData
                    val missionIDString = streamData.missionID
                    val tableData = RowUtil.fromTableData(tableDataString)
                    val resultTableName = streamData.resultTableName
                    val resultData = streamData.resultData
                    val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData
                    val recallDescribe = streamData.recallDescribe
                    val tag = TsData(runletName, functorName, "functor--correlationTable:$streamName1 and $streamName2", "", "")
                    val tagStr = tag.toString()
                    val newRecall = if (recallDescribe.isBlank()) {
                        tagStr
                    } else {
                        "$recallDescribe###$tagStr"
                    }

                    val length = value.arity
                    val newRow = if(length == 7){
                        val row = Row(length + calculateRow.arity)
                        for (i in 0 until length) {
                            row.setField(i, value.getField(i))
                        }
                        row.setField(6, newRecall)
                        for (i in length until row.arity) {
                            row.setField(i, calculateRow.getField(i - length))
                        }
                        row
                    }else{
                        val i1 = length + 1
                        val row = Row(i1 + calculateRow.arity)
                        for (i in 0 until length) {
                            row.setField(i, value.getField(i))
                        }
                        row.setField(length, newRecall)
                        for (i in i1 until row.arity) {
                            row.setField(i, calculateRow.getField(i - i1))
                        }
                        row
                    }
                    log.info("missionIDString1:$missionIDString")
                    if (missionIDIndex1 == -1) {
                        logger1.info("inFlinkStream1:$newRow")
                        out.collect(newRow)
                    } else {
                        // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                        val missionIDs = missionIDString.split(",")
                        for (missionID in missionIDs) {
                            log.info("missionID1:$missionID")
                            newRow.setField(missionIDIndex1, missionID)
                            logger1.info("inFlinkStream1:$newRow")
                            out.collect(newRow)
                        }
                    }
                }

                override fun processElement2(value: ObjectNode, ctx: Context, out: Collector<Row>) {
                    // do nothing
                }
            }, returnTypes1)
        val singleOutputStreamOperator1 = ProcessingTime().assignTimestampsAndWatermarks(singleSourceDataStream1)

        val singleSourceDataStream2 = inFlinkStream2.dataStream.flatMap { it: Row, out: Collector<Row> ->
            val log = LoggerFactory.getLogger(CorrelationTable::class.java)
            val streamData = RowTypeInfos.parse(it)
            val tableDataString = streamData.tableData
            val missionIDString = streamData.missionID
            val tableData = RowUtil.fromTableData(tableDataString)
            val resultTableName = streamData.resultTableName
            val resultData = streamData.resultData
            val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData

            val recallDescribe = streamData.recallDescribe
            val tag = TsData(runletName, functorName, "functor--correlationTable:$streamName1 and $streamName2", "", "")
            val tagStr = tag.toString()
            val newRecall = if (recallDescribe.isBlank()) {
                tagStr
            } else {
                "$recallDescribe###$tagStr"
            }

            val length = it.arity
            val newRow = if(length == 7){
                val row = Row(length + calculateRow.arity)
                for (i in 0 until length) {
                    row.setField(i, it.getField(i))
                }
                row.setField(6, newRecall)
                for (i in length until row.arity) {
                    row.setField(i, calculateRow.getField(i - length))
                }
                row
            }else{
                val i1 = length + 1
                val row = Row(i1 + calculateRow.arity)
                for (i in 0 until length) {
                    row.setField(i, it.getField(i))
                }
                row.setField(length, newRecall)
                for (i in i1 until row.arity) {
                    row.setField(i, calculateRow.getField(i - i1))
                }
                row
            }
            log.info("missionIDString2:$missionIDString")
            if (missionIDIndex2 == -1) {
                logger1.info("inFlinkStream2:$newRow")
                out.collect(newRow)
            } else {
                // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                val missionIDs = missionIDString.split(",")
                for (missionID in missionIDs) {
                    log.info("missionID2:$missionID")
                    newRow.setField(missionIDIndex2, missionID)
                    logger1.info("inFlinkStream2:$newRow")
                    out.collect(newRow)
                }
            }
        }.returns(returnTypes2)
        val singleOutputStreamOperator2 = ProcessingTime().assignTimestampsAndWatermarks(singleSourceDataStream2)

        val joinedStreams = singleOutputStreamOperator1.join(singleOutputStreamOperator2)

        val outputDS = if (indices1.size < 3) {
            val keySelector1 = KeySelectorUtil.getSelectorForKeys(Keys.ExpressionKeys(indices1.toIntArray(), returnTypes1) as Keys<Row>, returnTypes1, singleOutputStreamOperator1.executionConfig) as KeySelector<Row, Tuple>
            val keySelector2 = KeySelectorUtil.getSelectorForKeys(Keys.ExpressionKeys(indices2.toIntArray(), returnTypes2) as Keys<Row>, returnTypes2, singleOutputStreamOperator2.executionConfig) as KeySelector<Row, Tuple>
            joinedStreams.where(keySelector1)
                .equalTo(keySelector2)
                .window(TumblingProcessingTimeWindows.of(Time.of(windowSizeValue, timeUnit)))
                .apply({ row1, row2, out ->
                    logger1.info("row1:$row1")
                    logger1.info("row2:$row2")
                    val mainDataStreamRow = if (mainStreamName == streamName1) row1 else row2
                    val tableName = mainDataStreamRow.getField(tableNameIndex) as String
                    val rowModelID = if (modelIDIndex != -1) mainDataStreamRow.getField(modelIDIndex) as String else thisModelID
                    val missionID = if (missionIDIndex != -1) mainDataStreamRow.getField(missionIDIndex) as String else ""
                    val tableData = mainDataStreamRow.getField(tableDataIndex) as String
                    val calculateRow = if (resultDataIndex != -1) mainDataStreamRow.getField(resultDataIndex) as Row else RowUtil.fromTableData(tableData)
                    val recallDescribe = if (mainDataStreamRow.arity == 7) {
                        mainDataStreamRow.getField(6) as String
                    } else {
                        mainDataStreamRow.getField(recallDescribeIndex) as String
                    }
                    val rowTemp = Row(7)
                    rowTemp.setField(0, tableName)
                    rowTemp.setField(1, rowModelID)
                    rowTemp.setField(2, missionID)
                    rowTemp.setField(3, tableData)
                    rowTemp.setField(4, "correlationTable")
                    rowTemp.setField(5, calculateRow)
                    rowTemp.setField(6, recallDescribe)
                    if (criteria.filter(rowTemp)) {
                        val row = Row(7)
                        row.setField(0, tableName)
                        row.setField(1, rowModelID)
                        row.setField(2, missionID)
                        row.setField(3, tableData)
                        row.setField(4, "correlationTable")
                        row.setField(5, calculateRow)
                        row.setField(6, rowTemp.getField(6) as String)
                        out.collect(row)
                    }
                }, rowTypeInfo)
        } else {
            val keySelector1 = KeySelectorUtil.getSelectorForKeys(Keys.ExpressionKeys(indices1.toIntArray(), returnTypes1) as Keys<Row>, returnTypes1, singleSourceDataStream1.executionConfig) as KeySelector<Row, Tuple>
            val keySelector2 = KeySelectorUtil.getSelectorForKeys(Keys.ExpressionKeys(indices2.toIntArray(), returnTypes2) as Keys<Row>, returnTypes2, singleSourceDataStream2.executionConfig) as KeySelector<Row, Tuple>
            joinedStreams.where(keySelector1)
                .equalTo(keySelector2)
                .window(TumblingProcessingTimeWindows.of(Time.of(windowSizeValue, timeUnit)))
                .apply({ row1, row2, out ->
                    logger1.info("row1:$row1")
                    logger1.info("row2:$row2")
                    for (i in indices1.indices) {
                        val index1 = indices1[i]
                        val index2 = indices2[i]
                        val value1 = row1.getField(index1) as String
                        val value2 = row2.getField(index2) as String
                        logger1.info("correlationCondition:$value1--------$i")
                        logger1.info("correlationCondition:$value2--------$i")
                        if (value1 != value2) return@apply
                    }
                    val mainDataStreamRow = if (mainStreamName == streamName1) row1 else row2
                    val tableName = mainDataStreamRow.getField(tableNameIndex) as String
                    val rowModelID = if (modelIDIndex != -1) mainDataStreamRow.getField(modelIDIndex) as String else thisModelID
                    val missionID = if (missionIDIndex != -1) mainDataStreamRow.getField(missionIDIndex) as String else ""
                    val tableData = mainDataStreamRow.getField(tableDataIndex) as String
                    val calculateRow = if (resultDataIndex != -1) mainDataStreamRow.getField(resultDataIndex) as Row else RowUtil.fromTableData(tableData)
                    logger1.info("calculateRow:$calculateRow")
                    val recallDescribe = if (mainDataStreamRow.arity == 7) {
                        mainDataStreamRow.getField(6) as String
                    } else {
                        mainDataStreamRow.getField(recallDescribeIndex) as String
                    }
                    val rowTemp = Row(7)
                    rowTemp.setField(0, tableName)
                    rowTemp.setField(1, rowModelID)
                    rowTemp.setField(2, missionID)
                    rowTemp.setField(3, tableData)
                    rowTemp.setField(4, "correlationTable")
                    rowTemp.setField(5, calculateRow)
                    rowTemp.setField(6, recallDescribe)
                    if (criteria.filter(rowTemp)) {
                        val row = Row(7)
                        row.setField(0, tableName)
                        row.setField(1, rowModelID)
                        row.setField(2, missionID)
                        row.setField(3, tableData)
                        row.setField(4, "correlationTable")
                        row.setField(5, calculateRow)
                        row.setField(6, rowTemp.getField(6) as String)
                        out.collect(row)
                    }
                }, rowTypeInfo)
        }

        outputDS.transformation.name = runlet.name
        outputDS.transformation.parallelism = runlet.parallelism

        return mapOf("correlationTable" to FlinkStream(metadata, outputDS))
    }

}
