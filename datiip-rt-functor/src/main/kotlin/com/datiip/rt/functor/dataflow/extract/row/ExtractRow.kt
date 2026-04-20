package com.datiip.rt.functor.dataflow.extract.row

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.DataflowFunctor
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
import java.util.*
import java.util.concurrent.TimeUnit
import kotlin.math.min

/**
 * created by Xiao Zeng on 2020/9/14
 */
class ExtractRow(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    override fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>> {
        val logger = LoggerFactory.getLogger("ProcessAllWindowFunction")
        // 只能接收一个输入流
        val depends = runlet.depends
        if (depends.size > 1) {
            throw IllegalArgumentException("ExtractRow functor can only have one depend.")
        }
        val (dataflowName, streamName) = depends[0]
        val inFlinkStream = inputStreams[dataflowName]?.get(streamName)
            ?: throw IllegalArgumentException("Input stream not found")

        val inputTypeInfo = inFlinkStream.dataStream.type as RowTypeInfo
        val resultDataIndex = inputTypeInfo.getFieldIndex("resultData")
        val columns = if (resultDataIndex == -1) {
            // 是输入算子则使用tableData进行计算，输入算子的streamName是resourceID
            inFlinkStream.metadata.tables.find { it.name == streamName }?.columns?.map { it.name }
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

        val modelIDIndex = inputTypeInfo.getFieldIndex("modelID")
        val missionIDIndex = inputTypeInfo.getFieldIndex("missionID")

        val functor = runlet.functors[0]
        val properties = functor["properties"]

        val secondRowTypes = columns.map { Types.STRING }
        // 生成打平后的Row信息
        val returnTypes = if (inputTypeInfo.arity == 7) {
            RowTypeInfo(
                (inputTypeInfo.fieldTypes.toMutableList() + secondRowTypes).toTypedArray(),
                (inputTypeInfo.fieldNames.toMutableList() + columns).toTypedArray()
            )
        } else {
            RowTypeInfo(
                (inputTypeInfo.fieldTypes.toMutableList() + Types.STRING + secondRowTypes).toTypedArray(),
                (inputTypeInfo.fieldNames.toMutableList() + "recallDescribe" + columns).toTypedArray()
            )
        }

        val recallDescribeIndex = returnTypes.getFieldIndex("recallDescribe")

        val thisModelID = modelID
        val runletName = runlet.name
        val functorName = (functor["functor"] as TextNode).textValue()
        // 过滤出指定的资源数据、并且将数据进行打平
        val singleSourceDataStream = inFlinkStream.dataStream
            .connect(missionStream)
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
                    val tag = TsData(runletName, functorName, "extract row from start(0) to end", "", "")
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
                    if (missionIDIndex == -1) {
                        out.collect(newRow)
                    } else {
                        // 如果missionID存在，则需要进行拆分，因为后续会对missionID进行keyBy
                        val missionIDs = missionIDString.split(",")
                        for (missionID in missionIDs) {
                            newRow.setField(missionIDIndex, missionID)
                            out.collect(newRow)
                        }
                    }
                }

                override fun processElement2(message: ObjectNode, ctx: Context, out: Collector<Row>) {
                    // do nothing
                }
            }, returnTypes)

        // 数据时间窗口
        val windowSizeValue = (properties["windowSize"] as TextNode?)?.textValue()?.toLong() ?: 10L
        val timeUnitString = (properties["timeUnit"] as TextNode?)?.textValue() ?: "MINUTES"
        val timeUnit = TimeUnit.valueOf(timeUnitString)
        val windowSize = timeUnit.toMillis(windowSizeValue)
        // 分组字段配置
        val groupColumn = properties["groupColumn"] as ArrayNode
        val group = groupColumn.map { (it as TextNode).textValue() }
        val groupIndex = group.map {
            val index = returnTypes.getFieldIndex(it)
            if (index == -1) throw IllegalArgumentException("$it does not exist in resources $streamName")
            index
        }
        // 排序字段配置
        val orderColumn = (properties["sortColumn"] as TextNode).textValue()
        val sortIndex = returnTypes.getFieldIndex(orderColumn)
        if (sortIndex == -1) throw IllegalArgumentException("$orderColumn does not exist in resources $streamName")
        val conditionOrder = (properties["order"] as TextNode?)?.textValue()
        val order = if (conditionOrder.isNullOrEmpty()) OrderEnum.DESC else OrderEnum.valueOf(conditionOrder)
        // 提取数据的起始条数与终止条数，前包含后不包含，下标从0开始
        val start = (properties["start"] as TextNode?)?.textValue()?.toInt() ?: 0
        val end = (properties["end"] as TextNode?)?.textValue()?.toInt() ?: 1
        if (start < 0 || end < 0 || start > end) {
            throw IllegalArgumentException("start、end should not be negative or start is greater than end.")
        }
        // 排序值相同时的数据提取策略
        val extractValue = (properties["extract"] as TextNode?)?.textValue()
        val extract = if (extractValue.isNullOrEmpty()) SameValueTypeEnum.DISTINCT else SameValueTypeEnum.valueOf(extractValue)

        // 结果输出RowTypeInfo
        val fieldNames = listOf("start_time", "end_time") + columns
        val types = arrayOfNulls<TypeInformation<String>>(fieldNames.size)
        Arrays.fill(types, Types.STRING)
        val dataTypes = RowTypeInfo(
            types,
            fieldNames.toTypedArray()
        )

        val outDataStream = singleSourceDataStream
            .keyBy("missionID")
            .timeWindowAll(Time.milliseconds(windowSize))
            .process(object : ProcessAllWindowFunction<Row, Row, TimeWindow>() {

                override fun process(ctx: Context, iterator: MutableIterable<Row>, out: Collector<Row>) {
                    // 累计时间区间
                    val startTime = ctx.window().start
                    val endTime = ctx.window().end
                    // 分组
                    val groupM = if (group.isNotEmpty()) {
                        iterator.groupBy {
                            groupIndex.map { index -> it.getField(index) as String }.toList().joinToString("_")
                        }.toSortedMap()
                    } else {
                        iterator.groupBy {
                            it.getField(tableNameIndex) as String
                        }
                    }
                    // 组内排序
                    val orderedM = groupM.map { (key, value) ->
                        val sortedList = if (order == OrderEnum.ASC) {
                            value.sortedBy { it.getField(sortIndex) as String }
                        } else {
                            value.sortedByDescending { it.getField(sortIndex) as String }
                        }
                        key to sortedList
                    }.toMap()
                    // 根据排序规则提取数据
                    val strategy = SameValueStrategyFactory.getStrategy(extract, sortIndex)
                    // 根据提取规则排序后的结果数据
                    val sortedDataList = strategy.apply(orderedM)
                    // 提取需要的行
                    val extractDataList = if (start > sortedDataList.size) {
                        emptyList()
                    } else {
                        val endIndex = min(sortedDataList.size, end)
                        sortedDataList.subList(start, endIndex)
                    }
                    // 数据转换，转换成与returnTypeInfo相匹配的格式
                    val resultDataList = extractDataList.map {
                        val tableName = it.getField(tableNameIndex) as String
                        val tableDataString = it.getField(tableDataIndex) as String
                        val modelID = if (modelIDIndex != -1) it.getField(modelIDIndex) as String else thisModelID
                        val missionID = if (missionIDIndex != -1) it.getField(missionIDIndex) as String else ""
                        val tableData = RowUtil.fromTableData(tableDataString)

                        val calculateRow = if (resultDataIndex != -1) it.getField(resultDataIndex) as Row else tableData
                        val newRecall = it.getField(recallDescribeIndex) as String

                        val data = Row(calculateRow.arity + 2)
                        data.setField(0, startTime.toString())
                        data.setField(1, endTime.toString())
                        for (i in 0 until calculateRow.arity) {
                            data.setField(i + 2, calculateRow.getField(i))
                        }
                        val row = Row(7)
                        row.setField(0, tableName)
                        row.setField(1, modelID)
                        row.setField(2, missionID)
                        row.setField(3, tableDataString)
                        row.setField(4, "extractRow")
                        row.setField(5, data)
                        row.setField(6, newRecall)
                        row
                    }
                    // 输出数据
                    resultDataList.forEach {
                        out.collect(it)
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
        return mapOf("extractRow" to FlinkStream(inFlinkStream.metadata, outDataStream))
    }
}
