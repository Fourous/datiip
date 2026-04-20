package com.datiip.rt.functor.dataflow.pickingmetric

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.dataflow.async.AsyncFunctionFactory
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.datastream.AsyncDataStream
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.CoProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.concurrent.TimeUnit

/**
 * @ClassName PickMetricCompletion
 * @Description
 * @Author huyukang
 * @Date 2021/10/15  16:23
 **/
class PickMetricCompletion(val modelID: String, val runlet: Runlet) : DataflowFunctor {
    override fun invoke(inputStreams: Map<String, Map<String, FlinkStream<Row>>>, missionStream: DataStream<ObjectNode>): Map<String, FlinkStream<Row>> {
        // 只能接收一个输入流
        val depends = runlet.depends
        if (depends.size > 1) {
            throw IllegalArgumentException("PickMetricCompletion functor can only have one depend.")
        }
        val (dataflowName, streamName) = depends[0]
        val inFlinkStream = inputStreams[dataflowName]?.get(streamName)
            ?: throw IllegalArgumentException("Input stream not found")

        val inputTypeInfo = inFlinkStream.dataStream.type as RowTypeInfo
        // 不包含resultData一定是输入算子，如果是输入算子则使用tableData进行计算，否则使用resultData进行计算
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
        val logger11 = LoggerFactory.getLogger(PickMetricCompletion::class.java)
        logger11.info("=======columns:$columns")
        val functor = runlet.functors[0]
        val properties = functor["properties"]
        val timeOut = (properties["timeOut"] as TextNode?)?.textValue()?.toLong() ?: 10
        val timeUnitString = (properties["timeUnit"] as TextNode?)?.textValue() ?: TimeUnit.MINUTES.name
        val capacity = (properties["capacity"] as TextNode?)?.textValue()?.toInt() ?: 200
        val timeUnit = TimeUnit.valueOf(timeUnitString)


        val outColumns = listOf("completionColumn").toTypedArray()
        val types = arrayOf(Types.STRING)
        val dataTypes = RowTypeInfo(
            types,
            outColumns
        )


        val tempTypes = arrayOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING,
            Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING)
        val tempColumns = listOf("job", "task", "let", "pt", "ptd", "metric", "type", "et", "etd", "table", "value", "max", "min", "count", "mean", "rate", "batch").toTypedArray()
        val tempResultDataTypes = RowTypeInfo(
            tempTypes,
            tempColumns
        )

        val tempRowTypeInfo = RowTypeInfo(
            arrayOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, tempResultDataTypes, Types.STRING, Types.STRING, Types.INT, Types.STRING),
            arrayOf("tableName", "modelID", "missionID", "tableData", "resultTableName", "resultData", "recallDescribe", "dataFactoryInterfaceUrl", "retry", "tableUrl")
        )
        val thisModelID = modelID
        val runletName = runlet.name
        val functorName = (functor["functor"] as TextNode).textValue()
        val dataFactoryInterfaceUrl = ApplicationConfig.pickMetricCompletionUrl
        val tableUrl = ApplicationConfig.tableUrl
        val asyncFunction = AsyncFunctionFactory.getJsonCompletionHttpAsync(functorName)

        val singleOutputStreamOperator = inFlinkStream.dataStream
            .connect(missionStream)
            .process(object : CoProcessFunction<Row, ObjectNode, Row>() {

                private val logger = LoggerFactory.getLogger(PickMetricCompletion::class.java)

                private lateinit var objectMapper: ObjectMapper

                override fun open(parameters: Configuration) {
                    objectMapper = ObjectMapper().registerKotlinModule().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                }

                override fun processElement1(rowData: Row, ctx: Context, out: Collector<Row>) {
                    val streamData = RowTypeInfos.parse(rowData)
                    val tableName = streamData.tableName
                    val rowModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
                    val tableDataString = streamData.tableData
                    val missionIDString = streamData.missionID
                    val tableData = RowUtil.fromTableData(tableDataString)
                    val resultTableName = streamData.resultTableName
                    val resultData = streamData.resultData
                    val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData
                    val recallDescribe = streamData.recallDescribe
                    val tag = TsData(runletName, functorName, "origin picking metric jsonString to completion json", "", "")
                    val tagStr = tag.toString()
                    val newRecall = if (recallDescribe.isBlank()) {
                        tagStr
                    } else {
                        "$recallDescribe###$tagStr"
                    }
                    logger.info("calculateRow============${calculateRow}")
                    //val jsonStr = calculateRow.getField(index) as String
                    val jsonStr = calculateRow.getField(0) as String?
                    logger.info("jsonStr============${jsonStr}")
                    if (jsonStr.isNullOrEmpty()) {
                        return
                    }
                    val objectNode = objectMapper.readValue(jsonStr, ObjectNode::class.java)
                    logger.info("objectNode=======${objectNode}")
                    val job = objectNode["job"]?.textValue() ?: ""
                    val task = objectNode["task"]?.textValue() ?: ""
                    val let = objectNode["let"]?.textValue() ?: ""
                    val pt = objectNode["pt"]?.textValue() ?: ""
                    val ptd = objectNode["ptd"]?.textValue() ?: "0"
                    val metric = objectNode["metric"].textValue()
                    val et = objectNode["et"]?.textValue() ?: ""
                    val etd = objectNode["etd"]?.textValue() ?: "0"
                    val table = objectNode["table"]?.textValue() ?: ""
                    val value = if (objectNode.hasNonNull("value")) {
                        if (objectNode["value"].isNumber) objectNode["value"]?.numberValue().run {
                            this?.toString() ?: ""
                        } else objectNode["value"]?.textValue() ?: ""
                    } else {
                        ""
                    }

                    val type = objectNode["type"]?.textValue() ?: ""
                    val max = objectNode["max"]?.textValue() ?: ""
                    val min = objectNode["min"]?.textValue() ?: ""
                    val count = objectNode["count"]?.textValue() ?: ""
                    val mean = objectNode["mean"]?.textValue() ?: ""
                    val rate = objectNode["rate"]?.textValue() ?: ""
                    val batch = objectNode["batch"]?.textValue() ?: ""

                    logger.info("outColumns.size============${tempColumns.size}")
                    val resultRow = Row(tempColumns.size)
                    resultRow.setField(0, job)
                    resultRow.setField(1, task)
                    resultRow.setField(2, let)
                    resultRow.setField(3, pt)
                    resultRow.setField(4, ptd)
                    resultRow.setField(5, metric)
                    resultRow.setField(6, et)
                    resultRow.setField(7, etd)
                    resultRow.setField(8, table)
                    resultRow.setField(9, value)
                    resultRow.setField(10, type)
                    resultRow.setField(11, max)
                    resultRow.setField(12, min)
                    resultRow.setField(13, count)
                    resultRow.setField(14, mean)
                    resultRow.setField(15, rate)
                    resultRow.setField(16, batch)

                    val row = Row(10)
                    row.setField(0, tableName)
                    row.setField(1, rowModelID)
                    row.setField(2, missionIDString)
                    row.setField(3, tableDataString)
                    row.setField(4, "pickMetricJsonCompletion")
                    row.setField(5, resultRow)
                    row.setField(6, newRecall)
                    row.setField(7, dataFactoryInterfaceUrl)
                    row.setField(8, 1)
                    row.setField(9, tableUrl)
                    out.collect(row)
                }

                override fun processElement2(p0: ObjectNode, p1: Context, p2: Collector<Row>) {
                }
            }, tempRowTypeInfo).name("origin_json_parse_columns")


        val outDataStream = AsyncDataStream.unorderedWait(singleOutputStreamOperator, asyncFunction, timeOut, timeUnit, capacity)
            .name(runlet.name)
            .keyBy("tableName", "modelID", "missionID", "recallDescribe")
            .process(OriginMetricCompletionAggregateFunction())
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


        outDataStream.transformation.name = runlet.name
        outDataStream.parallelism = runlet.parallelism

        return mapOf("pickMetricJsonCompletion" to FlinkStream(inFlinkStream.metadata, outDataStream))
    }
}

