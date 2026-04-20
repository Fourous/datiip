package com.datiip.rt.functor.dataflow.correlation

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
 * created by YuKang Hu on 2020/9/21
 */
class ContentCorrelation(val modelID: String, val runlet: Runlet) : DataflowFunctor {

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
        val timeUnitString = (properties["timeUnit"] as TextNode?)?.textValue()
        val timeUnit = if (timeUnitString.isNullOrEmpty()) TimeUnit.MINUTES else TimeUnit.valueOf(timeUnitString)
        //指定主集合,按条件关联后输出主集合的数据
        val mainStreamName = (properties["main"] as TextNode).textValue()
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
        //提取字段
        val outColumns = (properties["outColumns"] as ArrayNode).map { (it as TextNode).textValue() }

        val (dataTypes, extractIndices) = if (mainStreamName == streamName1) {
            val indices = outColumns.map { returnTypes2.getFieldIndex(it) }
            // 检查副流的提取字段在副流中是否存在
            if (indices.contains(-1)) throw IllegalArgumentException("out columns does not exists in $streamName2")
            // 检查副流的提取字段在主流中是否存在，如果存在则重命名
            val extractColumns = outColumns.map {
                if (columns1.indexOf(it) != -1) it + "1" else it
            }
            val columns = (columns1 + extractColumns).toTypedArray()
            val types = arrayOfNulls<TypeInformation<String>>(columns.size)
            Arrays.fill(types, Types.STRING)
            RowTypeInfo(types, columns) to indices
        } else {
            val indices = outColumns.map { returnTypes1.getFieldIndex(it) }
            if (indices.contains(-1)) throw IllegalArgumentException("out columns does not exists in $streamName2")
            // 检查副流的提取字段在主流中是否存在，如果存在则重命名
            val extractColumns = outColumns.map {
                if (columns1.indexOf(it) != -1) it + "1" else it
            }
            val columns = (columns2 + extractColumns).toTypedArray()
            val types = arrayOfNulls<TypeInformation<String>>(columns.size)
            Arrays.fill(types, Types.STRING)
            RowTypeInfo(types, columns) to indices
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
        val thisModelID = modelID
        val runletName = runlet.name
        val functorName = (functor["functor"] as TextNode).textValue()
        val singleSourceDataStream1 = inFlinkStream1.dataStream.connect(missionStream)
            .process(object : CoProcessFunction<Row, ObjectNode, Row>() {
                val log = LoggerFactory.getLogger(ContentCorrelation::class.java)
                override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                    val streamData = RowTypeInfos.parse(value)
                    val tableDataString = streamData.tableData
                    val missionIDString = streamData.missionID
                    val tableData = RowUtil.fromTableData(tableDataString)
                    val resultTableName = streamData.resultTableName
                    val resultData = streamData.resultData
                    val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData
                    val recallDescribe = streamData.recallDescribe
                    val tag = TsData(runletName, functorName, "functor--contentCorrelation:$streamName1 and $streamName2", "", "")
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

                override fun processElement2(value: ObjectNode, ctx: Context, out: Collector<Row>) {
                    // do nothing
                }
            }, returnTypes1)
        val singleOutputStreamOperator1 = ProcessingTime().assignTimestampsAndWatermarks(singleSourceDataStream1)

        val singleSourceDataStream2 = inFlinkStream2.dataStream.flatMap { it: Row, out: Collector<Row> ->
            val log = LoggerFactory.getLogger(ContentCorrelation::class.java)
            val streamData = RowTypeInfos.parse(it)
            val tableDataString = streamData.tableData
            val missionIDString = streamData.missionID
            val tableData = RowUtil.fromTableData(tableDataString)
            val resultTableName = streamData.resultTableName
            val resultData = streamData.resultData
            val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData
            val recallDescribe = streamData.recallDescribe
            val tag = TsData(runletName, functorName, "functor--contentCorrelation:$streamName1 and $streamName2", "", "")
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

        val joinedStreams = singleOutputStreamOperator1.join(singleOutputStreamOperator2)
        val logger = LoggerFactory.getLogger("contentValue")
        val outputDS = if (indices1.size < 3) {
            val keySelector1 = KeySelectorUtil.getSelectorForKeys(Keys.ExpressionKeys(indices1.toIntArray(), returnTypes1) as Keys<Row>, returnTypes1, singleOutputStreamOperator1.executionConfig) as KeySelector<Row, Tuple>
            val keySelector2 = KeySelectorUtil.getSelectorForKeys(Keys.ExpressionKeys(indices2.toIntArray(), returnTypes2) as Keys<Row>, returnTypes2, singleOutputStreamOperator2.executionConfig) as KeySelector<Row, Tuple>
            logger.info("keySelector1:$keySelector1")
            logger.info("keySelector1:$keySelector2")
            joinedStreams.where(keySelector1)
                .equalTo(keySelector2)
                .window(TumblingProcessingTimeWindows.of(Time.of(windowSizeValue, timeUnit)))
                .apply({ row1, row2, out ->
                    logger.info("row1:$row1")
                    logger.info("row2:$row2")
                    val (mainDataStreamRow, auxiliaryDataStreamRow) = if (mainStreamName == streamName1) row1 to row2 else row2 to row1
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

                    var length = calculateRow.arity
                    val resultData = Row(calculateRow.arity + outColumns.size)
                    for (i in 0 until length) {
                        resultData.setField(i, calculateRow.getField(i))
                    }
                    for (extractIndex in extractIndices) {
                        resultData.setField(length++, auxiliaryDataStreamRow.getField(extractIndex))
                    }
                    val row = Row(7)
                    row.setField(0, tableName)
                    row.setField(1, rowModelID)
                    row.setField(2, missionID)
                    row.setField(3, tableData)
                    row.setField(4, "contentCorrelation")
                    row.setField(5, resultData)
                    row.setField(6, recallDescribe)
                    out.collect(row)
                }, rowTypeInfo)
        } else {
            val indices3: MutableList<Int> = mutableListOf()
            val indices4: MutableList<Int> = mutableListOf()
            indices3.add(indices1[0])
            indices3.add(indices1[1])
            indices4.add(indices2[0])
            indices4.add(indices2[1])
            val keySelector1 = KeySelectorUtil.getSelectorForKeys(Keys.ExpressionKeys(indices3.toIntArray(), returnTypes1) as Keys<Row>, returnTypes1, singleSourceDataStream1.executionConfig) as KeySelector<Row, Tuple>
            val keySelector2 = KeySelectorUtil.getSelectorForKeys(Keys.ExpressionKeys(indices4.toIntArray(), returnTypes2) as Keys<Row>, returnTypes2, singleSourceDataStream2.executionConfig) as KeySelector<Row, Tuple>
            logger.info("keySelector1:$keySelector1")
            logger.info("keySelector1:$keySelector2")
            joinedStreams.where(keySelector1)
                .equalTo(keySelector2)
                .window(TumblingProcessingTimeWindows.of(Time.of(windowSizeValue, timeUnit)))
                .apply({ row1, row2, out ->
                    logger.info("row1:$row1")
                    logger.info("row2:$row2")
                    for (i in indices1.indices) {
                        val index1 = indices1[i]
                        val index2 = indices2[i]
                        val value1 = row1.getField(index1) as String
                        val value2 = row2.getField(index2) as String
                        logger.info("contentCondition:$value1")
                        logger.info("contentCondition:$value2")
                        if (value1 != value2) return@apply
                    }

                    val (mainDataStreamRow, auxiliaryDataStreamRow) = if (mainStreamName == streamName1) row1 to row2 else row2 to row1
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

                    var length = calculateRow.arity
                    val resultData = Row(calculateRow.arity + outColumns.size)
                    for (i in 0 until length) {
                        resultData.setField(i, calculateRow.getField(i))
                    }
                    for (extractIndex in extractIndices) {
                        resultData.setField(length++, auxiliaryDataStreamRow.getField(extractIndex))
                    }
                    val row = Row(7)
                    row.setField(0, tableName)
                    row.setField(1, rowModelID)
                    row.setField(2, missionID)
                    row.setField(3, tableData)
                    row.setField(4, "contentCorrelation")
                    row.setField(5, resultData)
                    row.setField(6, recallDescribe)
                    out.collect(row)
                }, rowTypeInfo)
        }

        outputDS.transformation.name = runlet.name
        outputDS.transformation.parallelism = runlet.parallelism

        return mapOf("contentCorrelation" to FlinkStream(metadata, outputDS))
    }

}
