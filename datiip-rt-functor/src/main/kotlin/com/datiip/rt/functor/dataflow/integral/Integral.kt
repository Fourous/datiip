package com.datiip.rt.functor.dataflow.integral

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.dataflow.statistics.timestamp.ProcessingTime
import com.datiip.rt.metadata.MetaData
import com.datiip.rt.metadata.Table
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
import kotlin.math.min

/**
 * created by YuKang Hu on 2020/10/21
 */
class Integral(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    override fun invoke(inputStreams: Map<String, Map<String, FlinkStream<Row>>>, missionStream: DataStream<ObjectNode>): Map<String, FlinkStream<Row>> {
        //流的个数必须>=1
        val depends = runlet.depends
        if (depends.isEmpty()) {
            throw IllegalArgumentException("Integral functor cannot be empty of depend.")
        }
        // 每条流的相关信息,获取输入的datastream和它的metadata
        val tables = mutableListOf<Table>()
        val dataStreams = mutableListOf<DataStream<Row>>()
        val tableColumnsMap = mutableMapOf<String, List<String>>()
        depends.forEach {
            val (dataflowName, streamName) = it
            val inFlinkStream = inputStreams[dataflowName]?.get(streamName)
                ?: throw IllegalArgumentException("Input stream not found")
            tables.addAll(inFlinkStream.metadata.tables)
            dataStreams.add(inFlinkStream.dataStream)
            val inputTypeInfo = inFlinkStream.dataStream.type as RowTypeInfo
            // 不包含resultData一定是输入算子，如果是输入算子则使用tableData进行计算，否则使用resultData进行计算
            val resultDataIndex = inputTypeInfo.getFieldIndex("resultData")
            val columns = if (resultDataIndex == -1) {
                // 是输入算子则使用tableData进行计算，输入算子的streamName是resourceID
                inFlinkStream.metadata.tables.find { it1 -> it1.name == streamName }?.columns?.map { it2 -> it2.name }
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
            tableColumnsMap[streamName] = columns
        }

        val functor = runlet.functors[0]
        val properties = functor["properties"]
        // 窗口参数
        val windowSizeValue = (properties["windowSize"] as TextNode?)?.textValue()?.toLong() ?: 10L
        val timeUnitString = (properties["timeUnit"] as TextNode?)?.textValue() ?: "MINUTES"
        val timeUnit = TimeUnit.valueOf(timeUnitString)

        //积分字段
        val integralColumns = properties["integralColumns"] as ArrayNode
        if (integralColumns.size() != depends.size) {
            throw IllegalArgumentException("integralColumns size must be equal to depends size.")
        }
        var countWeight = 0
        val tableIndexMap = mutableMapOf<String, Int>()
        val tableWeightMap = mutableMapOf<String, Int>()
        val tableList = mutableListOf<String>()
        var minWeight = Int.MAX_VALUE
        integralColumns.forEach { streamConfig ->
            val config = streamConfig as ObjectNode
            val streamName = (config["stream"] as TextNode).textValue()
            val column = (config["column"] as TextNode).textValue()
            val weight = (config["weight"] as TextNode).textValue().toInt()
            val columns = tableColumnsMap[streamName]
            val index = columns!!.indexOf(column)
            if (index == -1) {
                throw IllegalArgumentException("$column is not exist in $streamName.")
            }
            tableList.add(streamName)
            tableIndexMap[streamName] = index
            tableWeightMap[streamName] = weight
            minWeight = min(minWeight, weight)
            countWeight += weight
        }

        //最小积分
        val minIntegral = (properties["minIntegral"] as TextNode?)?.textValue()?.toInt() ?: minWeight
        //最小关联度
        val minRelevancy = (properties["minRelevancy"] as TextNode?)?.textValue()?.toInt() ?: 1
        if (minIntegral < minWeight || minIntegral > countWeight) {
            throw IllegalArgumentException("minIntegral must be between $minWeight and $countWeight.")
        }
        if (minRelevancy < 1 || minRelevancy > depends.size) {
            throw IllegalArgumentException("minRelevancy must be between 1 and ${depends.size}.")
        }

        val integralColumnWeight = arrayOf("column", "weight")
        val integralColumnWeightTypes = arrayOfNulls<TypeInformation<String>>(integralColumnWeight.size)
        Arrays.fill(integralColumnWeightTypes, Types.STRING)
        val columnWeightTypes = RowTypeInfo(integralColumnWeightTypes, integralColumnWeight)
        val commonRowTypeInfo = RowTypeInfo(
            arrayOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, columnWeightTypes, Types.STRING),
            arrayOf("tableName", "modelID", "missionID", "tableData", "resultTableName", "resultData", "resultColumnWeight", "recallDescribe")
        )

        // 生成结果表结构
        val outColumns = arrayOf("resultColumn", "relevancy", "score", "labelTableWeight")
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
        val logger = LoggerFactory.getLogger("missionID")
        val rowList = dataStreams.map { dataStream ->
            val thisModelID = modelID
            val runletName = runlet.name
            val functorName = (functor["functor"] as TextNode).textValue()
            val outputStreamOperator = dataStream.flatMap { it: Row, out: Collector<Row> ->
                val streamData = RowTypeInfos.parse(it)
                val tableName = streamData.tableName
                val rowModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
                val missionIDStr = streamData.missionID
                logger.info("missionIDStr:$missionIDStr")
                val tableData = streamData.tableData
                val tableRow = RowUtil.fromTableData(tableData)
                val resultTableName = streamData.resultTableName
                val resultData = streamData.resultData

                val recallDescribe = streamData.recallDescribe
                val tag = TsData(runletName, functorName, "integral: field with weight,countRelevancy ", "", "")
                val tagStr = tag.toString()
                val newRecall = if (recallDescribe.isBlank()) {
                    tagStr
                } else {
                    "$recallDescribe###$tagStr"
                }
                val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableRow
                val index = if (resultTableName.isNotEmpty()) tableIndexMap[resultTableName] else tableIndexMap[tableName]
                val weight1 = if (resultTableName.isNotEmpty()) tableWeightMap[resultTableName] else tableWeightMap[tableName]
                val newRow = Row(2)
                newRow.setField(0, calculateRow.getField(index!!) as String)
                newRow.setField(1, weight1.toString())
                val flag = if (resultTableName.isNotEmpty()) resultTableName else tableName
                val row = Row(8)
                row.setField(0, tableName)
                row.setField(1, rowModelID)
                row.setField(2, missionIDStr)
                row.setField(3, tableData)
                row.setField(4, flag)
                row.setField(5, RowUtil.toTableData(calculateRow))
                row.setField(6, newRow)
                row.setField(7, newRecall)
                if (missionIDStr.isEmpty()) {
                    out.collect(row)
                } else {
                    // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                    val missionIDs = missionIDStr.split(",")
                    for (missionID in missionIDs) {
                        logger.info("missionID:$missionID")
                        row.setField(2, missionID)
                        out.collect(row)
                    }
                }
            }.returns(commonRowTypeInfo)
            val singleOutputStreamOperator = ProcessingTime().assignTimestampsAndWatermarks(outputStreamOperator)
            singleOutputStreamOperator
        }.toMutableList()

        val outDataStream: DataStream<Row> = if (rowList.size == 1) {
            val singleOutputStreamOperator = rowList[0]
            singleOutputStreamOperator.connect(missionStream)
                .process(object : CoProcessFunction<Row, ObjectNode, Row>() {
                    override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                        val tableName = value.getField(0) as String
                        val rowModelID = value.getField(1) as String
                        val missionIDStr = value.getField(2) as String
                        val tableData = value.getField(3) as String
                        val newRow = value.getField(6) as Row
                        val newRecall = value.getField(7) as String
                        val resultColumn = newRow.getField(0) as String
                        val score = newRow.getField(1) as String
                        val relevancy = 1
                        val result = Row(4)
                        result.setField(0, resultColumn)
                        result.setField(1, relevancy.toString())
                        result.setField(2, score)
                        result.setField(3, "$tableName:$score")
                        val row = Row(7)
                        row.setField(0, tableName)
                        row.setField(1, rowModelID)
                        row.setField(2, missionIDStr)
                        row.setField(3, tableData)
                        row.setField(4, "integral")
                        row.setField(5, result)
                        row.setField(6, newRecall)
                        out.collect(row)
                    }

                    override fun processElement2(p0: ObjectNode, p1: Context, p2: Collector<Row>) {
                    }

                }).returns(rowTypeInfo)
        } else {
            val iterator = rowList.iterator()
            val base = iterator.next()
            iterator.remove()
            val unionedTransforms: MutableList<StreamTransformation<Row>> = ArrayList()
            unionedTransforms.add(base.transformation)
            val var3: Array<DataStream<Row>> = rowList.toTypedArray()
            val var4: Int = rowList.size
            for (var5 in 0 until var4) {
                val newStream: DataStream<Row> = var3[var5]
                require(base.type == newStream.type) { "Cannot union streams of different types: " + base.type + " and " + newStream.type }
                unionedTransforms.add(newStream.transformation)
            }
            val unionDataStream = DataStream(base.executionEnvironment, UnionTransformation<Row>(unionedTransforms))
            val resultModelID = modelID

            unionDataStream.connect(missionStream)
                .process(object : CoProcessFunction<Row, ObjectNode, Row>() {
                    override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                        val tableName = value.getField(0) as String
                        val rowModelID = value.getField(1) as String
                        val missionIDStr = value.getField(2) as String
                        val tableData = value.getField(3) as String
                        val flag = value.getField(4) as String
                        val calculateData = value.getField(5) as String
                        val resultRow = value.getField(6) as Row
                        val newRecall = value.getField(7) as String
                        val row = Row(8)
                        row.setField(0, tableName)
                        row.setField(1, rowModelID)
                        row.setField(2, missionIDStr)
                        row.setField(3, tableData)
                        row.setField(4, flag)
                        row.setField(5, calculateData)
                        row.setField(6, resultRow)
                        row.setField(7, newRecall)
                        logger.info("row:$row")
                        out.collect(row)
                    }

                    override fun processElement2(p0: ObjectNode, p1: Context, p2: Collector<Row>) {
                    }

                },RowTypeInfo(
                    arrayOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, columnWeightTypes, Types.STRING),
                    arrayOf("tableName", "modelID", "missionID", "tableData", "resultTableName", "resultData", "resultColumnWeight", "recallDescribe")
                ))
                .keyBy("missionID")
                .timeWindowAll(Time.of(windowSizeValue, timeUnit))
                .process(object : ProcessAllWindowFunction<Row, Row, TimeWindow>() {
                    override fun process(ctx: Context, iter: MutableIterable<Row>, out: Collector<Row>) {
                        val groupBy1 = iter.groupBy { it.getField(2) as String }
                        groupBy1.forEach { (missionID, iterator) ->
                            val newRecall = iterator[0].getField(7) as String
                            val groupBy = iterator.groupBy { it.getField(4) as String }
                            val distinctMap = mutableMapOf<String, List<Row>>()
                            groupBy.forEach { (u, value) ->
                                distinctMap[u] = value.distinctBy { (it.getField(6) as Row).getField(0) as String }
                            }
                            val values = distinctMap.values
                            val combinedSet = mutableSetOf<String>()
                            val list = values.map {
                                val map = it.map { row ->
                                    row.getField(6) as Row
                                }
                                map
                            }
                            values.forEach { value ->
                                value.map {
                                    val key = (it.getField(6) as Row).getField(0) as String
                                    combinedSet.add(key)
                                }
                            }
                            combinedSet.forEach { column ->
                                var countRelevancy = 0
                                var score = 0
                                var labelTableWeight = ""
                                list.forEach {
                                    val list1 = it.map { row ->
                                        row.getField(0) as String
                                    }
                                    val weight = (it[0].getField(1) as String).toInt()
                                    labelTableWeight = "$column-$weight"
                                    if (list1.contains(column)) {
                                        countRelevancy += 1
                                        score += weight
                                    }
                                }
                                if (countRelevancy >= minRelevancy && score >= minIntegral) {
                                    val result = Row(4)
                                    result.setField(0, column)
                                    result.setField(1, countRelevancy.toString())
                                    result.setField(2, score.toString())
                                    result.setField(3, labelTableWeight)
                                    val row = Row(7)
                                    row.setField(0, "")
                                    row.setField(1, resultModelID)
                                    row.setField(2, missionID)
                                    row.setField(3, "")
                                    row.setField(4, "integral")
                                    row.setField(5, result)
                                    row.setField(6, newRecall)
                                    out.collect(row)
                                }
                            }
                        }

                    }
                }).returns(rowTypeInfo)
        }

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
        return mapOf("integral" to FlinkStream(MetaData(tables), outDataStream))
    }
}
