package com.datiip.rt.functor.dataflow.esmetric

import com.alibaba.fastjson.JSONObject
import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.CoProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory

/**
 * @ClassName MetricTypeValue
 * @Description
 * @Author huyukang
 * @Date 2021/7/29  9:26
 **/
class MetricTypeValue(val modelID: String, val runlet: Runlet) : DataflowFunctor {
    override fun invoke(inputStreams: Map<String, Map<String, FlinkStream<Row>>>, missionStream: DataStream<ObjectNode>): Map<String, FlinkStream<Row>> {
        // 只能接收一个输入流
        val depends = runlet.depends
        if (depends.size > 1) {
            throw IllegalArgumentException("Filter functor can only have one depend.")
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
        val logger11 = LoggerFactory.getLogger(MetricTypeValue::class.java)
        logger11.info("=======resultDataIndex:$resultDataIndex")
        logger11.info("=======columns:$columns")
        val functor = runlet.functors[0]
        val properties = functor["properties"]

        val parseJosn = (properties["jsonColumn"] as TextNode?)?.textValue() ?: "tags"
        val index = columns.indexOf(parseJosn)
        if (index == -1) {
            throw IllegalArgumentException("parseJosn column does not exists.")
        }

        val outColumns = listOf(
            "nodeId", "areaCode", "metricId", "metricValue", "beginTime", "endTime",
            "metricType", "neName",
            "metricValue1", "metricValue2", "metricValue3", "ip", "network", "port", "province",
            "ptEnd", "ptStart", "qaCode", "serviceName", "spcode", "table_name",
            "busiBeginTime", "busiEndTime", "uuid", "dataSource", "sourceName", "metricName",
            "jobName", "jobType", "letName", "letType", "dbId", "errorInfo").toTypedArray()
        val types = arrayOf(
            Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING,
            Types.STRING, Types.STRING,
            Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING,
            Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING,
            Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING,
            Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING)
        val dataTypes = RowTypeInfo(
            types,
            outColumns
        )

        val thisModelID = modelID
        val runletName = runlet.name
        val functorName = (functor["functor"] as TextNode).textValue()
        val outDataStream = inFlinkStream.dataStream
            .connect(missionStream)
            .process(object : CoProcessFunction<Row, ObjectNode, Row>() {

                private val logger = LoggerFactory.getLogger(MetricTypeValue::class.java)

                //private lateinit var objectMapper: ObjectMapper

                override fun open(parameters: Configuration) {
                    /*
                    objectMapper = ObjectMapper().registerKotlinModule().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    */
                }

                override fun processElement1(value: Row, ctx: Context, out: Collector<Row>) {
                    logger.info("value============${value}")
                    val streamData = RowTypeInfos.parse(value)
                    val tableName = streamData.tableName
                    val rowModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
                    val tableDataString = streamData.tableData
                    val missionIDString = streamData.missionID
                    val tableData = RowUtil.fromTableData(tableDataString)
                    val resultTableName = streamData.resultTableName
                    val resultData = streamData.resultData
                    val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData
                    val recallDescribe = streamData.recallDescribe
                    val tag = TsData(runletName, functorName, "parse es metric jsonString to column", "", "")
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
                    if (jsonStr.isNullOrEmpty() || !RowUtil.hasMetricParam(jsonStr)) {
                        throw IllegalArgumentException("jsonStr is Empty Or have not MetricParam(size:7)")
                    }
                    val objectNode = JSONObject.parse(jsonStr) as JSONObject
                    /*val objectNode = objectMapper.readValue(jsonStr, ObjectNode::class.java)
                    val nodeId = objectNode["node_id"].textValue()
                    val areaCode = objectNode["area_code"].textValue()
                    val metricId = objectNode["metric_id"].textValue()
                    val metricValue = objectNode["metric_value"].textValue()
                    val beginTime = objectNode["begin_time"].textValue()
                    val endTime = objectNode["end_time"].textValue()
                    val tags = objectNode["tags"].textValue()
                    logger.info("=======beginTime============${beginTime}")
                    logger.info("=======tags============${tags}")
                    val tagString = objectMapper.readValue(tags, ObjectNode::class.java)*/
                    val nodeId = objectNode["node_id"] as String
                    val areaCode = objectNode["area_code"] as String
                    val metricId = objectNode["metric_id"] as String
                    val metricValue = objectNode["metric_value"] as String
                    val beginTime = objectNode["begin_time"] as String
                    val endTime = objectNode["end_time"] as String
                    val tagString = objectNode["tags"] as JSONObject
                    val metricType = tagString["metric_type"] as String? ?: ""
                    val neName = tagString["ne_name"] as String? ?: ""
                    val metricValue1 = tagString["metric_value1"] as String? ?: ""
                    val metricValue2 = tagString["metric_value2"] as String? ?: ""
                    val metricValue3 = tagString["metric_value3"] as String? ?: ""
                    val ip = tagString["ip"] as String? ?: ""
                    val network = tagString["network"] as String? ?: ""
                    val port = tagString["port"] as String? ?: ""
                    val province = tagString["province"] as String? ?: ""
                    val ptEnd = tagString["pt_end"] as String? ?: ""
                    val ptStart = tagString["pt_start"] as String? ?: ""
                    val qaCode = tagString["qa_code"] as String? ?: ""
                    val serviceName = tagString["service_name"] as String? ?: ""
                    val spcode = tagString["spcode"] as String? ?: ""
                    val table_name = tagString["table_name"] as String? ?: ""
                    val busiBeginTime = tagString["busi_begin_time"] as String? ?: ""
                    val busiEndTime = tagString["busi_end_time"] as String? ?: ""
                    val uuid = tagString["uuid"] as String? ?: ""
                    val dataSource = tagString["data_source"] as String? ?: ""
                    val sourceName = tagString["source_name"] as String? ?: ""
                    val metricName = tagString["metric_name"] as String? ?: ""
                    val jobName = tagString["job_name"] as String? ?: ""
                    val jobType = tagString["job_type"] as String? ?: ""
                    val letName = tagString["let_name"] as String? ?: ""
                    val letType = tagString["let_type"] as String? ?: ""
                    val dbId = tagString["db_id"] as String? ?: ""
                    val errorInfo = tagString["error_info"] as String? ?: ""

                    logger.info("outColumns.size============${outColumns.size}")
                    val resultRow = Row(outColumns.size)
                    resultRow.setField(0, nodeId)
                    resultRow.setField(1, areaCode)
                    resultRow.setField(2, metricId)
                    resultRow.setField(3, metricValue)
                    resultRow.setField(4, beginTime)
                    resultRow.setField(5, endTime)
                    resultRow.setField(6, metricType)
                    resultRow.setField(7, neName)
                    resultRow.setField(8, metricValue1)
                    resultRow.setField(9, metricValue2)
                    resultRow.setField(10, metricValue3)
                    resultRow.setField(11, ip)
                    resultRow.setField(12, network)
                    resultRow.setField(13, port)
                    resultRow.setField(14, province)
                    resultRow.setField(15, ptEnd)
                    resultRow.setField(16, ptStart)
                    resultRow.setField(17, qaCode)
                    resultRow.setField(18, serviceName)
                    resultRow.setField(19, spcode)
                    resultRow.setField(20, table_name)
                    resultRow.setField(21, busiBeginTime)
                    resultRow.setField(22, busiEndTime)
                    resultRow.setField(23, uuid)
                    resultRow.setField(24, dataSource)
                    resultRow.setField(25, sourceName)
                    resultRow.setField(26, metricName)
                    resultRow.setField(27, jobName)
                    resultRow.setField(28, jobType)
                    resultRow.setField(29, letName)
                    resultRow.setField(30, letType)
                    resultRow.setField(31, dbId)
                    resultRow.setField(32, errorInfo)


                    val row = Row(7)
                    row.setField(0, tableName)
                    row.setField(1, rowModelID)
                    row.setField(2, missionIDString)
                    row.setField(3, tableDataString)
                    row.setField(4, "metricParse")
                    row.setField(5, resultRow)
                    row.setField(6, newRecall)
                    out.collect(row)
                }

                override fun processElement2(p0: ObjectNode?, p1: Context?, p2: Collector<Row>?) {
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

        outDataStream.transformation.name = runlet.name
        outDataStream.parallelism = runlet.parallelism

        return mapOf("metricParse" to FlinkStream(inFlinkStream.metadata, outDataStream))
    }
}
