package com.datiip.rt.functor.dataflow.voice.correlation

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.DataflowFunctor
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
import org.apache.flink.streaming.api.functions.co.ProcessJoinFunction
import org.apache.flink.streaming.api.operators.TwoInputStreamOperator
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.util.keys.KeySelectorUtil
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import sun.text.resources.cldr.kl.FormatData_kl
import java.util.*
import java.util.concurrent.TimeUnit

/**
 * @ClassName VoiceSplitCorrelation
 * @Description
 * @Author huyukang
 * @Date 2021/12/28  9:23
 **/
class VoiceSplitCorrelation(val modelID: String, val runlet: Runlet) : DataflowFunctor {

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
        val intervalTimeSize = (properties["intervalTimeSize"] as TextNode?)?.textValue()?.toLong() ?: 3L
        val timeUnitString = (properties["timeUnit"] as TextNode?)?.textValue() ?: "MINUTES"
        val timeUnit = TimeUnit.valueOf(timeUnitString)

        val newColumn1 = columns1.toMutableList()
        newColumn1.add("dataSystemTime1")
        val newColumn2 = columns2.toMutableList()
        newColumn2.add("dataSystemTime2")
        // 将二级Row打平，转换成一级Row，用于where  equalTo得到key
        val secondRowTypes1 = columns1.map { Types.STRING }
        val newSecondRowTypes1 = newColumn1.map { Types.STRING }
        // 生成打平后的Row信息
        val returnTypes1 = RowTypeInfo(
            (listOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING,
                RowTypeInfo(secondRowTypes1.toTypedArray(), columns1.toTypedArray()), Types.STRING) + newSecondRowTypes1)
                .toTypedArray(),
            (listOf("tableName", "modelID", "missionID", "tableData", "resultTableName",
                "resultData", "recallDescribe") + newColumn1).toTypedArray()
        )
        val timeIndex1 = returnTypes1.getFieldIndex("dataSystemTime1")
        val secondRowTypes2 = newColumn2.map { Types.STRING }
        val newSecondRowTypes2 = newColumn2.map { Types.STRING }
        val returnTypes2 = RowTypeInfo(
            (listOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING,
                RowTypeInfo(secondRowTypes2.toTypedArray(), columns2.toTypedArray()), Types.STRING) + newSecondRowTypes2)
                .toTypedArray(),
            (listOf("tableName", "modelID", "missionID", "tableData", "resultTableName",
                "resultData", "recallDescribe") + newColumn2).toTypedArray()
        )
        val timeIndex2 = returnTypes2.getFieldIndex("dataSystemTime2")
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
                val log = LoggerFactory.getLogger(VoiceSplitCorrelation::class.java)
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
                    val tag = TsData(runletName, functorName, "functor--VoiceSplitCorrelation:process $streamName1 " +
                        "data", "", "")
                    val tagStr = tag.toString()
                    val newRecall = if (recallDescribe.isBlank()) {
                        tagStr
                    } else {
                        "$recallDescribe###$tagStr"
                    }
                    val length = 7
                    val newRow = Row(7 + calculateRow.arity + 1)
                    newRow.setField(0, tableName)
                    newRow.setField(1, rowModelID)
                    newRow.setField(2, missionIDString)
                    newRow.setField(3, tableDataString)
                    newRow.setField(4, "voiceSplitCorrelation")
                    newRow.setField(5, calculateRow)
                    newRow.setField(6, newRecall)
                    for (i in length until newRow.arity - 1) {
                        newRow.setField(i, calculateRow.getField(i - length))
                    }
                    newRow.setField(newRow.arity - 1, System.currentTimeMillis().toString())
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
            .name("singleSourceDataStream1 transform")
        val singleOutputStreamOperator1 = IntervalJoinEventTime(timeIndex1)
            .assignTimestampsAndWatermarks(singleSourceDataStream1)
            .name("DataStream1 assignTimestamps")


        val singleSourceDataStream2 = inFlinkStream2.dataStream.flatMap { it: Row, out: Collector<Row> ->
            val logger = LoggerFactory.getLogger(VoiceSplitCorrelation::class.java)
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
            val tag = TsData(runletName, functorName, "functor--VoiceSplitCorrelation:process $streamName2 data",
                "", "")
            val tagStr = tag.toString()
            val newRecall = if (recallDescribe.isBlank()) {
                tagStr
            } else {
                "$recallDescribe###$tagStr"
            }
            val length = 7
            val newRow = Row(7 + calculateRow.arity + 1)
            newRow.setField(0, tableName)
            newRow.setField(1, rowModelID)
            newRow.setField(2, missionIDString)
            newRow.setField(3, tableDataString)
            newRow.setField(4, "voiceSplitCorrelation")
            newRow.setField(5, calculateRow)
            newRow.setField(6, newRecall)
            for (i in length until newRow.arity - 1) {
                newRow.setField(i, calculateRow.getField(i - length))
            }
            newRow.setField(newRow.arity - 1, System.currentTimeMillis().toString())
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
            .name("singleSourceDataStream2 transform")

        val singleOutputStreamOperator2 = IntervalJoinEventTime(timeIndex2)
            .assignTimestampsAndWatermarks(singleSourceDataStream2)
            .name("DataStream2 assignTimestamps")

        // 关联
        val keySelector1 = KeySelectorUtil.getSelectorForKeys(Keys.ExpressionKeys(indices1.toIntArray(), returnTypes1) as Keys<Row>, returnTypes1, singleOutputStreamOperator1.executionConfig) as KeySelector<Row, Tuple>
        val keySelector2 = KeySelectorUtil.getSelectorForKeys(Keys.ExpressionKeys(indices2.toIntArray(), returnTypes2) as Keys<Row>, returnTypes2, singleOutputStreamOperator2.executionConfig) as KeySelector<Row, Tuple>
        /*val outputStreamOperator1 = singleOutputStreamOperator1
            .connect(missionStream)
            .process(object : CoProcessFunction<Row, ObjectNode, Row>() {

                override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                    out.collect(value)
                }

                override fun processElement2(message: ObjectNode, ctx: Context, out: Collector<Row>) {
                    // do nothing
                }
            }, returnTypes1)*/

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
            .keyBy(keySelector1)
            .intervalJoin(singleOutputStreamOperator2.keyBy(keySelector2))
            .between(Time.seconds(0), Time.of(intervalTimeSize, timeUnit))
            .process(object : ProcessJoinFunction<Row, Row, Row>() {
                override fun processElement(value1: Row, value2: Row, ctx: Context, out: Collector<Row>) {
                    val intArray = intArrayOf(0, 1, 2, 3, 4, 5, 6)
                    val row1 = Row.project(value1, intArray)
                    val row2 = Row.project(value2, intArray)
                    val modelID = row1.getField(1) as String
                    val missionID = row1.getField(2) as String
                    val calculateRow1 = row1.getField(5) as Row
                    val calculateRow2 = row2.getField(5) as Row
                    val row3 = Row(calculateRow1.arity + calculateRow2.arity)
                    for (i in 0 until calculateRow1.arity) {
                        row3.setField(i, calculateRow1.getField(i))
                    }
                    for (i in calculateRow1.arity until row3.arity) {
                        row3.setField(i, calculateRow2.getField(i - calculateRow1.arity))
                    }
                    val recall1 = row1.getField(6) as String
                    val recall2 = row2.getField(6) as String

                    val row = Row(7)
                    row.setField(0, "")
                    row.setField(1, modelID)
                    row.setField(2, missionID)
                    row.setField(3, "")
                    row.setField(4, "voiceSplitCorrelation")
                    row.setField(5, row3)
                    row.setField(6, "$recall1###$recall2")
                    out.collect(row)
                }
            }, rowTypeInfo)


        val Str = "¤"
        /*val outDataStream2 = singleOutputStreamOperator2
            .keyBy(keySelector2)
            .intervalJoin(outputStreamOperator1.keyBy(keySelector1))
            .between(Time.seconds(0), Time.of(intervalTimeSize, timeUnit))
            .process(object : ProcessJoinFunction<Row, Row, Row>() {
                override fun processElement(value2: Row, value1: Row, ctx: Context, out: Collector<Row>) {
                    val intArray = intArrayOf(0, 1, 2, 3, 4, 5, 6)
                    val row1 = Row.project(value1, intArray)
                    val row2 = Row.project(value2, intArray)
                    val modelID = row1.getField(1) as String
                    val missionID = row1.getField(2) as String
                    val calculateRow1 = row1.getField(5) as Row
                    val calculateRow2 = row2.getField(5) as Row
                    val row3 = Row(calculateRow1.arity + calculateRow2.arity)
                    for (i in 0 until calculateRow1.arity) {
                        row3.setField(i, calculateRow1.getField(i))
                    }
                    for (i in calculateRow1.arity until row3.arity) {
                        row3.setField(i, calculateRow2.getField(i - calculateRow1.arity))
                    }
                    val recall1 = row1.getField(6) as String
                    val recall2 = row2.getField(6) as String

                    val row = Row(7)
                    row.setField(0, "")
                    row.setField(1, modelID)
                    row.setField(2, missionID)
                    row.setField(3, "")
                    row.setField(4, "voiceSplitCorrelation")
                    row.setField(5, row3)
                    row.setField(6, "$recall1###$recall2")
                    out.collect(row)
                }
            }, rowTypeInfo)

        val outDataStream = outDataStream1.filter {
            val row1 = it.getField(5) as Row
            val row2Data = outDataStream2.map { it1 ->
                val row2 = it1.getField(5) as Row
                row2
            }
            row1 != row2Data
        }.union(outDataStream2)*/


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

        return mapOf("voiceSplitCorrelation" to FlinkStream(metadata, outDataStream))
    }
}
