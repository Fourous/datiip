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
import org.apache.flink.api.common.state.ListState
import org.apache.flink.api.common.state.ListStateDescriptor
import org.apache.flink.api.common.state.MapState
import org.apache.flink.api.common.state.MapStateDescriptor
import org.apache.flink.api.common.state.ValueState
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.functions.KeySelector
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator
import org.apache.flink.streaming.api.functions.AssignerWithPeriodicWatermarks
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.streaming.api.functions.co.CoProcessFunction
import org.apache.flink.streaming.api.watermark.Watermark
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.util.keys.KeySelectorUtil
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.*
import java.util.concurrent.TimeUnit
import kotlin.math.max

/**
 * @ClassName VoiceSplitCorrelation2
 * @Description
 * @Author huyukang
 * @Date 2022/1/6  10:08
 **/

class VoiceSplitCorrelation2(val modelID: String, val runlet: Runlet) : DataflowFunctor {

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
        //val streamExecutionEnvironment1 = inFlinkStream1.dataStream.executionEnvironment
        //streamExecutionEnvironment1.streamTimeCharacteristic = TimeCharacteristic.EventTime

//        //设置检查点间隔时间
//        streamExecutionEnvironment1.enableCheckpointing(60000L)
//        //设置检查点模式
//        streamExecutionEnvironment1.checkpointConfig.checkpointingMode = CheckpointingMode.EXACTLY_ONCE
//        //设置并发检查点数量
//        streamExecutionEnvironment1.checkpointConfig.maxConcurrentCheckpoints = 2
//        //设置检查点在外部持久化
//        streamExecutionEnvironment1.checkpointConfig.enableExternalizedCheckpoints(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION)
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
        //val modelIDIndex1 = inputTypeInfo1.getFieldIndex("modelID")
        val missionIDIndex1 = inputTypeInfo1.getFieldIndex("missionID")

        // 流2的相关信息
        val (dataflowName2, streamName2) = depends[1]
        val inFlinkStream2 = inputStreams[dataflowName2]?.get(streamName2)
            ?: throw IllegalArgumentException("Input stream not found")
        //val streamExecutionEnvironment2 = inFlinkStream2.dataStream.executionEnvironment
        //streamExecutionEnvironment2.streamTimeCharacteristic = TimeCharacteristic.EventTime
//        //设置检查点间隔时间
//        streamExecutionEnvironment2.enableCheckpointing(60000L)
//        //设置检查点模式
//        streamExecutionEnvironment2.checkpointConfig.checkpointingMode = CheckpointingMode.EXACTLY_ONCE
//        //设置并发检查点数量
//        streamExecutionEnvironment2.checkpointConfig.maxConcurrentCheckpoints = 2
//        //设置检查点在外部持久化
//        streamExecutionEnvironment2.checkpointConfig.enableExternalizedCheckpoints(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION)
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
        //val modelIDIndex2 = inputTypeInfo2.getFieldIndex("modelID")
        val missionIDIndex2 = inputTypeInfo2.getFieldIndex("missionID")

        val metadata = MetaData(inFlinkStream1.metadata.tables + inFlinkStream2.metadata.tables)

        val functor = runlet.functors[0]
        val properties = functor["properties"]
        // 窗口参数
        val intervalTimeSize = (properties["windowSize"] as TextNode?)?.textValue()?.toLong() ?: 3L
        val timeUnitString = (properties["timeUnit"] as TextNode?)?.textValue() ?: "MINUTES"
        val timeUnit = TimeUnit.valueOf(timeUnitString)

        // 将二级Row打平，转换成一级Row，用于where  equalTo得到key
        val secondRowTypes1 = columns1.map { Types.STRING }
        // 生成打平后的Row信息
        val returnTypes1 = RowTypeInfo(
            (listOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING,
                RowTypeInfo(secondRowTypes1.toTypedArray(), columns1.toTypedArray()), Types.STRING, Types.STRING) + secondRowTypes1)
                .toTypedArray(),
            (listOf("tableName", "modelID", "missionID", "tableData", "resultTableName",
                "resultData", "recallDescribe", "timeInterval") + columns1).toTypedArray()
        )
        val secondRowTypes2 = columns2.map { Types.STRING }
        val returnTypes2 = RowTypeInfo(
            (listOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING,
                RowTypeInfo(secondRowTypes2.toTypedArray(), columns2.toTypedArray()), Types.STRING, Types.STRING) + secondRowTypes2)
                .toTypedArray(),
            (listOf("tableName", "modelID", "missionID", "tableData", "resultTableName",
                "resultData", "recallDescribe", "timeInterval") + columns2).toTypedArray()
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
        if (indices1.size != indices2.size || indices1.size <= 2 || indices2.size <= 2) {
            throw IllegalArgumentException("conditionColumns columns is not matched.")
        }
        if (indices1.contains(-1) || indices2.contains(-1)) {
            throw IllegalArgumentException("correlation columns does not exists.")
        }

        //结果表结构
        /*// key：原始数据所在的位置下标，value：该数据在结果表中的下标位置
        val mappingIndex2 = mutableListOf<Pair<Int, Int>>()
        // 第二类数据去除与第一类重复的字段之后剩余的字段列表
        val otherColumns = mutableListOf<String>()
        var cursor = columns1.size
        for (i in columns2.indices) {
            val column = columns2[i]
            val firstIndex = columns1.indexOfFirst { it.equals(column, true) }
            val index = if (firstIndex != -1) {
                firstIndex
            } else {
                // 如果不存在，则向后添加该字段
                otherColumns.add(column)
                cursor++
            }
            mappingIndex2.add(i to index)
        }*/
        val finalColumns = mutableListOf<String>()
        val aSidindex = columns1.indexOf(returnTypes1.fieldNames[indices1[1]])
        val aVoiceseqindex = columns1.indexOf(returnTypes1.fieldNames[indices1[indices1.size - 1]])
        val bSidindex = columns2.indexOf(returnTypes2.fieldNames[indices2[1]])
        val bVoiceseqindex = columns2.indexOf(returnTypes2.fieldNames[indices2[indices2.size - 1]])
        for (i in 1 until indices1.size) {
            finalColumns.add(returnTypes1.fieldNames[i])
        }
        // value：原始数据所在的位置下标，key：该数据在结果表中的下标位置
        val mappingIndex1 = mutableListOf<Pair<Int, Int>>()
        var count1 = indices1.size - 1
        for (s in columns1.indices) {
            if (s != aSidindex && s != aVoiceseqindex) {
                mappingIndex1.add(count1 to s)
                count1++
            }
        }
        val mappingIndex22 = mutableListOf<Pair<Int, Int>>()
        var count2 = columns1.size
        for (s in columns2.indices) {
            if (s != bSidindex && s != bVoiceseqindex) {
                mappingIndex22.add(count2 to s)
                count2++
            }
        }
        for (s in columns1) {
            if (s != returnTypes1.fieldNames[indices1[1]] && s != returnTypes1.fieldNames[indices1[indices1.size - 1]]) {
                finalColumns.add("a_$s")
            }
        }
        for (s in columns2) {
            if (s != returnTypes2.fieldNames[indices2[1]] && s != returnTypes2.fieldNames[indices2[indices2.size - 1]]) {
                finalColumns.add("b_$s")
            }
        }
        val outColumns = finalColumns.toTypedArray()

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
        /*val timeColumnA = (properties["timeColumnA"] as TextNode).textValue()
        val timeColumnB = (properties["timeColumnB"] as TextNode).textValue()
        val indexA = returnTypes1.getFieldIndex(timeColumnA)
        val indexB = returnTypes1.getFieldIndex(timeColumnB)
        if (indexA == -1) {
            throw IllegalArgumentException("$timeColumnA of $stream1 does not exists.")
        }
        if (indexB == -1) {
            throw IllegalArgumentException("$timeColumnB of $stream2 does not exists.")
        }*/
        val maxOutOfOrderness = Time.of(intervalTimeSize, timeUnit).toMilliseconds()

        val singleSourceDataStream1 = inFlinkStream1.dataStream.connect(missionStream)
            .process(object : CoProcessFunction<Row, ObjectNode, Row>() {
                val log = LoggerFactory.getLogger(VoiceSplitCorrelation2::class.java)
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
                    val tag = TsData(runletName, functorName, "functor--voiceSplitCorrelation:process_stream_data " +
                        "stream1", "", "")
                    val tagStr = tag.toString()
                    val newRecall = if (recallDescribe.isBlank()) {
                        tagStr
                    } else {
                        "$recallDescribe###$tagStr"
                    }
                    val length = 8
                    if (calculateRow.arity != columns1.size) {
                        log.info("row1 length:${calculateRow.arity}")
                        return
                    }
                    val newRow = Row(length + calculateRow.arity)
                    newRow.setField(0, tableName)
                    newRow.setField(1, rowModelID)
                    newRow.setField(2, missionIDString)
                    newRow.setField(3, tableDataString)
                    newRow.setField(4, "voiceSplitCorrelation")
                    newRow.setField(5, calculateRow)
                    newRow.setField(6, newRecall)
                    newRow.setField(7, maxOutOfOrderness.toString())
                    for (i in length until newRow.arity) {
                        newRow.setField(i, calculateRow.getField(i - length))
                    }
                    log.info("newRow1:$newRow")
                    if (missionIDIndex1 == -1) {
                        out.collect(newRow)
                    } else {
                        // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                        val missionIDs = missionIDString.split(",")
                        for (missionID in missionIDs) {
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
        //singleSourceDataStream1.parallelism = 1
        /*val singleOutputStreamOperator1 = VoiceEventTime(indexA, maxOutOfOrderness)
            .assignTimestampsAndWatermarks(singleSourceDataStream1)
            .name("DataStream1 assignTimestamps")*/
        /*val singleOutputStreamOperator1 = singleSourceDataStream1.assignTimestampsAndWatermarks(VoiceEventTime2
        (indexA, 0L))
            .setParallelism(1)
            .name("DataStream1 assignTimestamps")*/
        //singleSourceDataStream1.executionConfig.autoWatermarkInterval = 200L
        /*val singleOutputStreamOperator1 = singleSourceDataStream1.assignTimestampsAndWatermarks(object :
            BoundedOutOfOrdernessTimestampExtractor<Row>(Time.of(intervalTimeSize, timeUnit)) {
            override fun extractTimestamp(value: Row): Long {
                val eventTimeStr = value.getField(indexA) as String
                val timeStr = eventTimeStr.substring(3, 17)
                return TimeStr2Format.timeMillisFromTimeStr(timeStr)
            }
        }).setParallelism(1).name("DataStream1 assignTimestamps")*/
        /*val singleOutputStreamOperator1 = singleSourceDataStream1.assignTimestampsAndWatermarks(VoiceEventTimePunctuated(indexA, maxOutOfOrderness))
            .setParallelism(1)
            .name("DataStream1 assignTimestamps")*/

        val singleOutputStreamOperator1 = singleSourceDataStream1.assignTimestampsAndWatermarks(object :
            AssignerWithPeriodicWatermarks<Row> {
            private var curWatermark = Long.MIN_VALUE
            override fun extractTimestamp(value: Row, p1: Long): Long {
                val currentTimeMillis = System.currentTimeMillis()
                val now = max(currentTimeMillis, this.curWatermark)
                this.curWatermark = now
                return currentTimeMillis
            }

            override fun getCurrentWatermark(): Watermark {
                val currentTimeMillis = System.currentTimeMillis()
                val now = max(currentTimeMillis, this.curWatermark)
                this.curWatermark = now
                return Watermark(curWatermark - 1L)
            }

        })


        val singleSourceDataStream2 = inFlinkStream2.dataStream.flatMap { it: Row, out: Collector<Row> ->
            val logger = LoggerFactory.getLogger(VoiceSplitCorrelation2::class.java)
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
            val tag = TsData(runletName, functorName, "functor--voiceSplitCorrelation:process_stream_data stream2",
                "", "")
            val tagStr = tag.toString()
            val newRecall = if (recallDescribe.isBlank()) {
                tagStr
            } else {
                "$recallDescribe###$tagStr"
            }
            if (calculateRow.arity != columns2.size) {
                logger.info("row2 length:${calculateRow.arity}")
                return@flatMap
            }
            val length = 8
            val newRow = Row(length + calculateRow.arity)
            newRow.setField(0, tableName)
            newRow.setField(1, rowModelID)
            newRow.setField(2, missionIDString)
            newRow.setField(3, tableDataString)
            newRow.setField(4, "voiceSplitCorrelation")
            newRow.setField(5, calculateRow)
            newRow.setField(6, newRecall)
            newRow.setField(7, maxOutOfOrderness.toString())
            for (i in length until newRow.arity) {
                newRow.setField(i, calculateRow.getField(i - length))
            }
            logger.info("newRow2:$newRow")
            if (missionIDIndex2 == -1) {
                out.collect(newRow)
            } else {
                // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                val missionIDs = missionIDString.split(",")
                for (missionID in missionIDs) {
                    newRow.setField(missionIDIndex2, missionID)
                    out.collect(newRow)
                }
            }
        }.returns(returnTypes2)
            .name("singleSourceDataStream2 transform")
        //singleSourceDataStream2.parallelism = 1
        /*val singleOutputStreamOperator2 = VoiceEventTime(indexB, maxOutOfOrderness)
            .assignTimestampsAndWatermarks(singleSourceDataStream2)
            .name("DataStream2 assignTimestamps")*/
        val singleOutputStreamOperator2 = singleSourceDataStream2.assignTimestampsAndWatermarks(object :
            AssignerWithPeriodicWatermarks<Row> {
            private var curWatermark = Long.MIN_VALUE
            override fun extractTimestamp(value: Row, p1: Long): Long {
                val currentTimeMillis = System.currentTimeMillis()
                val now = max(currentTimeMillis, this.curWatermark)
                this.curWatermark = now
                return currentTimeMillis
            }

            override fun getCurrentWatermark(): Watermark {
                val currentTimeMillis = System.currentTimeMillis()
                val now = max(currentTimeMillis, this.curWatermark)
                this.curWatermark = now
                return Watermark(curWatermark - 1L)
            }

        })
        /*val singleOutputStreamOperator2 = singleSourceDataStream2.assignTimestampsAndWatermarks(VoiceEventTime2
        (indexB, 0L))
            .setParallelism(1)
            .name("DataStream2 assignTimestamps")*/
        //singleSourceDataStream2.executionConfig.autoWatermarkInterval = 200L
        /*val singleOutputStreamOperator2 = singleSourceDataStream2.assignTimestampsAndWatermarks(object : BoundedOutOfOrdernessTimestampExtractor<Row>(Time.of(intervalTimeSize, timeUnit)) {
            override fun extractTimestamp(value: Row): Long {
                val eventTimeStr = value.getField(indexB) as String
                val timeStr = eventTimeStr.substring(3, 17)
                return TimeStr2Format.timeMillisFromTimeStr(timeStr)
            }
        }).setParallelism(1).name("DataStream2 assignTimestamps")*/

        /*val singleOutputStreamOperator2 = singleSourceDataStream2.assignTimestampsAndWatermarks(VoiceEventTimePunctuated(indexB, maxOutOfOrderness))
            .setParallelism(1)
            .name("DataStream2 assignTimestamps")
*/
        /*val listRow1 = mutableListOf<SingleOutputStreamOperator<Row>>()
        listRow1.add(singleOutputStreamOperator1)

        listRow1.groupBy {
        }*/

        // 关联
        val keySelector1 = KeySelectorUtil.getSelectorForKeys(Keys.ExpressionKeys(indices1.toIntArray(), returnTypes1) as Keys<Row>, returnTypes1, singleOutputStreamOperator1.executionConfig) as KeySelector<Row, Tuple>
        val keySelector2 = KeySelectorUtil.getSelectorForKeys(Keys.ExpressionKeys(indices2.toIntArray(), returnTypes2) as Keys<Row>, returnTypes2, singleOutputStreamOperator2.executionConfig) as KeySelector<Row, Tuple>
        val logger = LoggerFactory.getLogger(VoiceSplitCorrelation2::class.java)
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
            .window(TumblingProcessingTimeWindows.of(Time.of(intervalTimeSize, timeUnit)))
            .apply({ first: Iterable<Row>, second: Iterable<Row>, out: Collector<Row> ->
                /*logger.info("otherColumns:$otherColumns")
                logger.info("rowTypeInfo:$rowTypeInfo")
                logger.info("first Iterable:$first")
                logger.info("second Iterable:$second")*/
                val countMap1 = first.groupBy {
                    val sid1 = it.getField(indices1[1]) as String
                    val voiceId1 = it.getField(indices1[indices1.size - 1]) as String
                    "$sid1;$voiceId1"
                }.map {
                    it.key to it.value
                }.toMap()
                val countMap2 = second.groupBy {
                    val sid2 = it.getField(indices2[1]) as String
                    val voiceId2 = it.getField(indices2[indices2.size - 1]) as String
                    "$sid2;$voiceId2"
                }.map {
                    it.key to it.value
                }.toMap()
                /*logger.info("countMap1:$countMap1")
                logger.info("countMap2:$countMap2")*/
                if (countMap1.isNullOrEmpty() && countMap2.isNullOrEmpty()) {
                    logger.info("this time:$countMap1 and $countMap2 is empty!")
                    return@apply
                }
                if (countMap1.isNullOrEmpty()) {
                    countMap2.forEach { (t, u) ->
                        val secondStream = u.first()
                        val originSecondRowTableName = secondStream.getField(0) as String
                        val originSecondRowModelID = secondStream.getField(1) as String
                        val originSecondRowMissionID = secondStream.getField(2) as String
                        val originSecondRowDataStr = secondStream.getField(3) as String
                        val originSecondRowResultTableName = secondStream.getField(4) as String
                        val originSecondRowData = secondStream.getField(5) as Row
                        val originSecondRowRecall = secondStream.getField(6) as String
                        val maxOutOf = secondStream.getField(7) as String
                        val resultData = Row(outColumns.size)
                        resultData.setField(0, originSecondRowData.getField(bSidindex))
                        resultData.setField(indices2.size - 2, originSecondRowData.getField(bVoiceseqindex))
                        for (mapping in mappingIndex22) {
                            resultData.setField(mapping.first, originSecondRowData.getField(mapping.second))
                        }
                        val row = Row(9)
                        row.setField(0, originSecondRowTableName)
                        row.setField(1, originSecondRowModelID)
                        row.setField(2, originSecondRowMissionID)
                        row.setField(3, originSecondRowDataStr)
                        row.setField(4, originSecondRowResultTableName)
                        row.setField(5, resultData)
                        row.setField(6, originSecondRowRecall)
                        row.setField(7, t)
                        row.setField(8, maxOutOf)
                        out.collect(row)
                    }
                } else {
                    countMap1.forEach { (t, u) ->
                        val list2 = countMap2[t] ?: emptyList()
                        if (list2.isNullOrEmpty()) {
                            val firstStream = u.first()
                            val originFirstRowTableName = firstStream.getField(0) as String
                            val originFirstRowModelID = firstStream.getField(1) as String
                            val originFirstRowMissionID = firstStream.getField(2) as String
                            val originFirstRowDataStr = firstStream.getField(3) as String
                            val originFirstRowResultTableName = firstStream.getField(4) as String
                            val originFirstRowData = firstStream.getField(5) as Row
                            val originFirstRowRecall = firstStream.getField(6) as String
                            val maxOutOf = firstStream.getField(7) as String
                            val resultData = Row(outColumns.size)
                            resultData.setField(0, originFirstRowData.getField(aSidindex))
                            resultData.setField(indices1.size - 2, originFirstRowData.getField(aVoiceseqindex))
                            for (i in mappingIndex1) {
                                resultData.setField(i.first, originFirstRowData.getField(i.second))
                            }
                            val row = Row(9)
                            row.setField(0, originFirstRowTableName)
                            row.setField(1, originFirstRowModelID)
                            row.setField(2, originFirstRowMissionID)
                            row.setField(3, originFirstRowDataStr)
                            row.setField(4, originFirstRowResultTableName)
                            row.setField(5, resultData)
                            row.setField(6, originFirstRowRecall)
                            row.setField(7, t)
                            row.setField(8, maxOutOf)
                            out.collect(row)
                        } else {
                            val firstStream = u.first()
                            val secondStream = list2.first()
                            val originFirstRowTableName = firstStream.getField(0) as String
                            val originFirstRowModelID = firstStream.getField(1) as String
                            val originFirstRowMissionID = firstStream.getField(2) as String
                            val originRowDataStr = ""
                            val originFirstRowResultTableName = firstStream.getField(4) as String
                            val originFirstRowData = firstStream.getField(5) as Row
                            val originSecondRowData = secondStream.getField(5) as Row
                            val maxOutOf = firstStream.getField(7) as String
                            val newRecall = TsData(runletName, functorName,
                                "functor--voiceSplitCorrelation:$streamName1 connect $streamName2",
                                "", "").toString()
                            val resultData = Row(outColumns.size)
                            resultData.setField(0, originFirstRowData.getField(aSidindex))
                            resultData.setField(indices1.size - 2, originFirstRowData.getField(aVoiceseqindex))
                            for (i in mappingIndex1) {
                                resultData.setField(i.first, originFirstRowData.getField(i.second))
                            }
                            for (mapping in mappingIndex22) {
                                resultData.setField(mapping.first, originSecondRowData.getField(mapping.second))
                            }
                            val row = Row(9)
                            row.setField(0, originFirstRowTableName)
                            row.setField(1, originFirstRowModelID)
                            row.setField(2, originFirstRowMissionID)
                            row.setField(3, originRowDataStr)
                            row.setField(4, originFirstRowResultTableName)
                            row.setField(5, resultData)
                            row.setField(6, newRecall)
                            row.setField(7, t)
                            row.setField(8, maxOutOf)
                            out.collect(row)
                        }
                    }
                }
            }, RowTypeInfo(
                arrayOf(
                    Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, dataTypes, Types.STRING,
                    Types.STRING, Types.STRING
                ),
                arrayOf(
                    "tableName", "modelID", "missionID", "tableData", "resultTableName", "resultData",
                    "recallDescribe", "sidAndVoiceSplitId", "timeInterval"
                )
            ))
            .keyBy("missionID", "timeInterval")
            .process(object : KeyedProcessFunction<Tuple, Row, Row>() {

                @Transient
                private lateinit var lastTimeState: ValueState<Long>
                @Transient
                private lateinit var sidAndVoiceSpiltId: MapState<String, Int>

                @Transient
                private lateinit var idAndRow: MapState<String, Row>

                @Transient
                private lateinit var idAndTimestamp: MapState<String, Long>

                /*@Transient
                private lateinit var keyList: ListState<String>*/

                private val log = LoggerFactory.getLogger(VoiceSplitCorrelation2::class.java)

                override fun open(parameters: Configuration) {
                    val lastStateDescriptor: ValueStateDescriptor<Long> = ValueStateDescriptor("lastTimestamp", Long::class.java)
                    val descriptorConut: MapStateDescriptor<String, Int> = MapStateDescriptor("sidAndVoiceID",
                        TypeInformation.of(String::class.java), TypeInformation.of(Int::class.java))

                    val descriptorRow: MapStateDescriptor<String, Row> = MapStateDescriptor("idAndRow",
                        TypeInformation.of(String::class.java), TypeInformation.of(Row::class.java))
                    val descriptorTime: MapStateDescriptor<String, Long> = MapStateDescriptor("idAndTime",
                        TypeInformation.of(String::class.java), TypeInformation.of(Long::class.java))
                    /*val allId: ListStateDescriptor<String> = ListStateDescriptor("allKey",
                        TypeInformation.of(String::class.java))
                    keyList = runtimeContext.getListState(allId)*/
                    lastTimeState = runtimeContext.getState(lastStateDescriptor)
                    sidAndVoiceSpiltId = runtimeContext.getMapState(descriptorConut)

                    idAndRow = runtimeContext.getMapState(descriptorRow)
                    idAndTimestamp = runtimeContext.getMapState(descriptorTime)
                }

                override fun processElement(inRow: Row, ctx: Context, out: Collector<Row>) {
                    log.info("data into keyBy!")
                    log.info("ctx currentWatermark:${ctx.timerService().currentWatermark()}")

                    val tableName = inRow.getField(0) as String
                    val modelID = inRow.getField(1) as String
                    val missionID = inRow.getField(2) as String
                    val dataStr = inRow.getField(3) as String
                    val resultTableName = inRow.getField(4) as String
                    val dataRow = inRow.getField(5) as Row
                    val recall = inRow.getField(6) as String
                    val sidAndVoiceId = inRow.getField(7) as String
                    val timeInterval = (inRow.getField(8) as String).toLong()
                    val lastTime = lastTimeState.value() ?: Long.MAX_VALUE
                    if (lastTime == Long.MAX_VALUE) {
                        lastTimeState.update(System.currentTimeMillis())
                        ctx.timerService().registerProcessingTimeTimer(System.currentTimeMillis() + timeInterval)
                    }
                    val key = sidAndVoiceSpiltId.get(sidAndVoiceId) ?: 0
                    if (key == 0 && recall.contains("process_stream_data")) {
                        sidAndVoiceSpiltId.put(sidAndVoiceId, key + 1)
                        idAndRow.put(sidAndVoiceId, inRow)
                        idAndTimestamp.put(sidAndVoiceId, System.currentTimeMillis())
                        return
                    }

                    if (key > 0) {
                        log.warn("data had delay!$sidAndVoiceId had ${key + 1} times!")
                        val lastInRow = idAndRow.get(sidAndVoiceId)
                        val lastRow = lastInRow.getField(5) as Row
                        //val lastRecall = lastInRow.getField(6) as String
                        val lastTimestamp = idAndTimestamp.get(sidAndVoiceId)
                        if (System.currentTimeMillis() - lastTimestamp <= timeInterval) {
                            sidAndVoiceSpiltId.remove(sidAndVoiceId)
                            idAndRow.remove(sidAndVoiceId)
                            idAndTimestamp.remove(sidAndVoiceId)
                            val lastData = RowUtil.toTableData(lastRow)
                            val curData = RowUtil.toTableData(dataRow)
                            val lastDataList = lastData.split("|++|")
                            val curDataList = curData.split("|++|")
                            val resultData = Row(lastDataList.size)
                            for (i in lastDataList.indices) {
                                val nowValue = if (lastDataList[i].isBlank()) {
                                    curDataList[i]
                                } else {
                                    lastDataList[i]
                                }
                                resultData.setField(i, nowValue)
                            }
                            val newRecall = TsData(runletName, functorName,
                                "functor--voiceSplitCorrelation:$streamName1 connect $streamName2",
                                "", "").toString()

                            val row = Row(7)
                            row.setField(0, tableName)
                            row.setField(1, modelID)
                            row.setField(2, missionID)
                            row.setField(3, "")
                            row.setField(4, resultTableName)
                            row.setField(5, resultData)
                            row.setField(6, newRecall)
                            out.collect(row)

                        }/* else {
                            //此时AB两条流时间超过碰撞时间，只输出lastRow
                            val row = Row(7)
                            row.setField(0, tableName)
                            row.setField(1, modelID)
                            row.setField(2, missionID)
                            row.setField(3, RowUtil.toTableData(lastRow))
                            row.setField(4, resultTableName)
                            row.setField(5, lastRow)
                            row.setField(6, lastRecall)
                            out.collect(row)
                        }*/
                    }


                    /*if (lastTime != Long.MAX_VALUE && System.currentTimeMillis() >= lastTime + timeInterval) {
                        lastTimeState.update(System.currentTimeMillis())
                        val values = idAndRow.values().iterator()
                        sidAndVoiceSpiltId.clear()
                        idAndRow.clear()
                        idAndTimestamp.clear()
                        while (values.hasNext()){
                            val nextRow = values.next()
                            val tableNameH = nextRow.getField(0) as String
                            val modelIDH = nextRow.getField(1) as String
                            val missionIDH = nextRow.getField(2) as String
                            val dataStrH = nextRow.getField(3) as String
                            val resultTableNameH = nextRow.getField(4) as String
                            val dataRowH = nextRow.getField(5) as Row
                            val recallH = nextRow.getField(6) as String
                            val row = Row(7)
                            row.setField(0, tableNameH)
                            row.setField(1, modelIDH)
                            row.setField(2, missionIDH)
                            row.setField(3, dataStrH)
                            row.setField(4, resultTableNameH)
                            row.setField(5, dataRowH)
                            row.setField(6, recallH)
                            out.collect(row)
                        }
                    }*/

                    if (dataStr.isBlank()) {
                        val row = Row(7)
                        row.setField(0, tableName)
                        row.setField(1, modelID)
                        row.setField(2, missionID)
                        row.setField(3, dataStr)
                        row.setField(4, resultTableName)
                        row.setField(5, dataRow)
                        row.setField(6, recall)
                        out.collect(row)
                    }

                }


                //此处将状态中在时间间隔内未能匹配的key单独输出,故最终结果中可能有A、B两条流都单条输出的情况
                override fun onTimer(timestamp: Long, ctx: OnTimerContext, out: Collector<Row>) {
                    log.info("into onTimer!")
                    val timeInterval = ctx.currentKey.getField<String>(1).toLong()
                    if (timestamp >= lastTimeState.value() + timeInterval) {
                        lastTimeState.clear()
                        val values = idAndRow.values().iterator()
                        sidAndVoiceSpiltId.clear()
                        idAndRow.clear()
                        idAndTimestamp.clear()
                        //log.info("idAndRow key :${idAndRow.keys()}")
                        while (values.hasNext()) {
                            log.info("out data")
                            val nextRow = values.next()
                            val tableNameH = nextRow.getField(0) as String
                            val modelIDH = nextRow.getField(1) as String
                            val missionIDH = nextRow.getField(2) as String
                            val dataStrH = nextRow.getField(3) as String
                            val resultTableNameH = nextRow.getField(4) as String
                            val dataRowH = nextRow.getField(5) as Row
                            val recallH = nextRow.getField(6) as String
                            val row = Row(7)
                            row.setField(0, tableNameH)
                            row.setField(1, modelIDH)
                            row.setField(2, missionIDH)
                            row.setField(3, dataStrH)
                            row.setField(4, resultTableNameH)
                            row.setField(5, dataRowH)
                            row.setField(6, recallH)
                            out.collect(row)
                        }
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

        return mapOf("voiceSplitCorrelation" to FlinkStream(metadata, outDataStream))
    }
}
