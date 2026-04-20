package com.datiip.rt.functor.dataflow.intersection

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
 * created by Xiao Zeng on 2020/10/14
 */
class Intersection(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    override fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>> {
        // 必须是两个输入流
        val depends = runlet.depends
        if (depends.size != 2) {
            throw IllegalArgumentException("intersection functor must have two depend.")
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
        if (indices1.size != 2 || indices2.size != 2) {
            throw IllegalArgumentException("only one pair of field correlation is allowed.")
        }
        val resultColumn = (properties["resultColumn"] as TextNode).textValue()
        val correlation = (properties["correlation"] as TextNode?)?.textValue()?.toInt() ?: 2
        val resultType = (properties["resultType"] as TextNode?)?.textValue() ?: "mainResult"


        // resultType 为detailResult时计算结果表的结构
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
        val outColumns = if(resultType == "mainResult" || resultType == "allResult"){
            if (streamName1 == streamName2) {
                arrayOf(resultColumn, "correlation", "total", "streamName1_A", "streamName2_B")
            } else {
                arrayOf(resultColumn, "correlation", "total", "streamName1", "streamName2")
            }
        }else{
            (columns1+otherColumns).toTypedArray()
        }


        val types = arrayOfNulls<TypeInformation<String>>(outColumns.size)
        Arrays.fill(types, Types.STRING)
        val dataTypes = RowTypeInfo(
            types,
            outColumns
        )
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

        val logger = LoggerFactory.getLogger("intersection")
        val thisModelID = modelID
        val runletName = runlet.name
        val functorName = (functor["functor"] as TextNode).textValue()
        // 打平流1
        val singleSourceDataStream1 = inFlinkStream1.dataStream.connect(missionStream)
            .process(object : CoProcessFunction<Row, ObjectNode, Row>() {

                override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                    val streamData = RowTypeInfos.parse(value)
                    val tableDataString = streamData.tableData
                    val tableData = RowUtil.fromTableData(tableDataString)
                    val resultTableName = streamData.resultTableName
                    val resultData = streamData.resultData
                    val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData
                    val missionIDString = streamData.missionID

                    val recallDescribe = streamData.recallDescribe
                    val tag = TsData(runletName, functorName, "functor--intersection:$streamName1 and $streamName2", "", "")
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
                    logger.info("missionIDString1:$missionIDString")
                    if (missionIDIndex1 == -1) {
                        out.collect(newRow)
                    } else {
                        // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                        val missionIDs = missionIDString.split(",")
                        for (missionID in missionIDs) {
                            logger.info("missionID1:$missionID")
                            newRow.setField(missionIDIndex1, missionID)
                            logger.info("inFlinkStream1 newRow1:$newRow")
                            out.collect(newRow)
                        }
                    }
                }

                override fun processElement2(value: ObjectNode, ctx: Context, out: Collector<Row>) {
                    // do nothing
                }
            }, returnTypes1)
        val singleOutputStreamOperator1 = ProcessingTime().assignTimestampsAndWatermarks(singleSourceDataStream1)
        // 打平流2
        val singleSourceDataStream2 = inFlinkStream2.dataStream.flatMap { it: Row, out: Collector<Row> ->
            val streamData = RowTypeInfos.parse(it)
            val tableDataString = streamData.tableData
            val tableData = RowUtil.fromTableData(tableDataString)
            val resultTableName = streamData.resultTableName
            val resultData = streamData.resultData
            val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData
            val missionIDString = streamData.missionID

            val recallDescribe = streamData.recallDescribe
            val tag = TsData(runletName, functorName, "functor--intersection:$streamName1 and $streamName2", "", "")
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
            logger.info("missionIDString2:$missionIDString")
            if (missionIDIndex2 == -1) {
                out.collect(newRow)
            } else {
                // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                val missionIDs = missionIDString.split(",")
                for (missionID in missionIDs) {
                    logger.info("missionID2:$missionID")
                    newRow.setField(missionIDIndex2, missionID)
                    logger.info("inFlinkStream2 newRow2:$newRow")
                    out.collect(newRow)
                }
            }
        }.returns(returnTypes2)

        // 提取时间，用于窗口时间的触发
        val singleOutputStreamOperator2 = ProcessingTime().assignTimestampsAndWatermarks(singleSourceDataStream2)

        // 关联
        //val index1 = indices1[0]
        //val index2 = indices2[0]
        logger.info("indices1:$indices1")
        logger.info("indices2:$indices2")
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
            .window(TumblingProcessingTimeWindows.of(Time.milliseconds(windowSize)))
            .apply({ first: Iterable<Row>, second: Iterable<Row>, out: Collector<Row> ->
                logger.info("first Iterable:$first")
                logger.info("second Iterable:$second")
                if(resultType == "mainResult" || resultType == "allResult"){
                    val countMap1 = first.groupBy { it.getField(indices1[1]) as String }.map {
                        it.key to it.value.size
                    }.toMap()
                    val countMap2 = second.groupBy { it.getField(indices2[1]) as String }.map {
                        it.key to it.value.size
                    }.toMap()
                    countMap1.filter { countMap2.containsKey<String>(it.key) }.forEach { (t, u) ->
                        val count2 = countMap2[t] ?: 0
                        val total = u + count2
                        var missionID: String
                        first.forEach {
                            missionID = it.getField(missionIDIndex1) as String
                            val recallDescribe = if (it.arity == 7) {
                                it.getField(6) as String
                            } else {
                                it.getField(recallDescribeIndex1) as String
                            }
                            val resultStr = StringBuilder()
                            for (i in 1 until indices1.size) {
                                resultStr.append(it.getField(indices1[i]) as String)
                                resultStr.append(" ")
                            }
                            if (total >= correlation) {
                                val resultData = Row(dataTypes.arity)
                                resultData.setField(0, resultStr.toString())
                                resultData.setField(1, correlation.toString())
                                resultData.setField(2, total.toString())
                                resultData.setField(3, u.toString())
                                resultData.setField(4, count2.toString())
                                val row = Row(7)
                                row.setField(0, "")
                                row.setField(1, thisModelID)
                                row.setField(2, missionID)
                                row.setField(3, "")
                                row.setField(4, "intersection")
                                row.setField(5, resultData)
                                row.setField(6, recallDescribe)
                                out.collect(row)
                            }
                        }

                    }
                }

                if(resultType == "detailResult"){
                    val countMap1 = first.groupBy { it.getField(indices1[1]) as String }
                    val countMap2 = second.groupBy { it.getField(indices2[1]) as String }
                    countMap1.filter { countMap2.containsKey<String>(it.key) }.forEach { (t, u) ->
                        val list2 = countMap2[t] ?: emptyList()
                        u.forEach {
                            val recallDescribe = if (it.arity == 7) {
                                it.getField(6) as String
                            } else {
                                it.getField(recallDescribeIndex1) as String
                            }
                            val row1 = Row(columns1.size)
                            val length = if(inputTypeInfo1.arity == 7){
                                inputTypeInfo1.arity
                            }else{
                                inputTypeInfo1.arity + 1
                            }

                            for(i in length until returnTypes1.arity){
                                row1.setField(i-length,it.getField(i))
                            }
                            val resultData = Row(outColumns.size)
                            for (i in columns1.indices) {
                                resultData.setField(i,row1.getField(i))
                            }
                            val missionID = it.getField(missionIDIndex1) as String
                            val row = Row(7)
                            row.setField(0, "")
                            row.setField(1, thisModelID)
                            row.setField(2, missionID)
                            row.setField(3, "")
                            row.setField(4, "intersection")
                            row.setField(5, resultData)
                            row.setField(6, recallDescribe)
                            out.collect(row)
                        }
                        list2.forEach {
                            val recallDescribe = if (it.arity == 7) {
                                it.getField(6) as String
                            } else {
                                it.getField(recallDescribeIndex1) as String
                            }
                            val row2 = Row(columns2.size)
                            val length = if(inputTypeInfo2.arity == 7){
                                inputTypeInfo2.arity
                            }else{
                                inputTypeInfo2.arity + 1
                            }
                            for(i in length until returnTypes2.arity){
                                row2.setField(i-length,it.getField(i))
                            }
                            val resultData = Row(outColumns.size)
                            val missionID = it.getField(missionIDIndex2) as String
                            for (mapping in mappingIndex2) {
                                resultData.setField(mapping.second, row2.getField(mapping.first))
                            }
                            val row = Row(7)
                            row.setField(0, "")
                            row.setField(1, thisModelID)
                            row.setField(2, missionID)
                            row.setField(3, "")
                            row.setField(4, "intersection")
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
        return mapOf("intersection" to FlinkStream(metadata, outDataStream))
    }

}

