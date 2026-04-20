package com.datiip.rt.functor.dataflow.esmetric.wttfrontjk

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.metadata.MetaData
import com.datiip.rt.metadata.Table
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.api.common.state.MapStateDescriptor
import org.apache.flink.api.common.typeinfo.BasicTypeInfo
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction
import org.apache.flink.streaming.api.transformations.StreamTransformation
import org.apache.flink.streaming.api.transformations.UnionTransformation
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.*

/**
 * @ClassName WTTFrontSystem
 * @Description
 * @Author huyukang
 * @Date 2021/8/2  09:15
 **/
class WTTFrontSystem(val modelID: String, private val runlet: Runlet) : DataflowFunctor {
    companion object {

        val wttRulesM = MapStateDescriptor<String, WTTCondition>("wttRules",
            BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(WTTCondition::class.java))
    }

    override fun invoke(inputStreams: Map<String, Map<String, FlinkStream<Row>>>, missionStream: DataStream<ObjectNode>): Map<String, FlinkStream<Row>> {
        // 获取输入的datastream和它的metadata
        val tables = mutableListOf<Table>()
        val dataStreams = mutableListOf<DataStream<Row>>()
        val tableColumnsM = mutableMapOf<String, List<String>>()
        runlet.depends.forEach {
            val streamName = it.stream
            val streamList = inputStreams[it.name] ?: throw IllegalArgumentException("runlet not found, ${it.name}")
            val flinkStream = streamList[streamName]
                ?: throw IllegalArgumentException("Input stream not found, $streamName")
            tables.addAll(flinkStream.metadata.tables)
            // 获取前置输入的rowTypeInfo
            val inputTypeInfo = flinkStream.dataStream.type as RowTypeInfo
            // 不包含resultData一定是输入算子，如果是输入算子则使用tableData进行计算，否则使用resultData进行计算
            val resultDataIndex = inputTypeInfo.getFieldIndex("resultData")
            val logger = LoggerFactory.getLogger(WTTFrontSystem::class.java)
            val columns = if (resultDataIndex == -1) {
                // 是输入算子则使用tableData进行计算，输入算子的streamName是resourceID
                flinkStream.metadata.tables.find { table -> table.name == streamName }?.columns?.map { it.name }
                    ?: throw IllegalArgumentException("$streamName does not exists.")
            } else {
                // 使用resultData进行计算
                (inputTypeInfo.getTypeAt<Row>(resultDataIndex) as RowTypeInfo).fieldNames.toList()
            }

            logger.info("WTTFrontSystem-------columns:${columns}")
            val thisModelID = modelID
            val runletName = runlet.name
            val functor = runlet.functors[0]
            val functorName = (functor["functor"] as TextNode).textValue()
            val typeInfo = RowTypeInfo(
                arrayOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, TypeInformation.of(Row::class.java), Types.STRING),
                arrayOf("tableName", "modelID", "missionID", "tableData", "resultTableName", "resultData", "recallDescribe")
            )

            // 转换成相同的格式类型，用于后续的算子union
            val singleOutputStreamOperator = flinkStream.dataStream.map { value ->
                val streamData = RowTypeInfos.parse(value)
                val tableName = streamData.tableName
                val dataModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
                val missionID = streamData.missionID
                val tableDataString = streamData.tableData
                val tableData = RowUtil.fromTableData(tableDataString)
                val calculateRow = if (resultDataIndex != -1) streamData.resultData else tableData
                val recallDescribe = streamData.recallDescribe
                logger.info("WTTFrontSystem-------recallDescribe:${recallDescribe}")

                val tag = TsData(runletName, functorName, "metric data WTT", "", "")
                val tagStr = tag.toString()
                val newRecall = if (recallDescribe.isBlank()) {
                    tagStr
                } else {
                    "$recallDescribe###$tagStr"
                }
                val row = Row(7)
                row.setField(0, tableName)
                row.setField(1, dataModelID)
                row.setField(2, missionID)
                row.setField(3, tableDataString)
                row.setField(4, streamName)
                row.setField(5, calculateRow)
                row.setField(6, newRecall)
                row
            }.returns(typeInfo)
            dataStreams.add(singleOutputStreamOperator)
            tableColumnsM[streamName] = columns
        }

        val stream = if (dataStreams.size == 1) {
            dataStreams[0]
        } else {
            val iterator = dataStreams.iterator()
            val base = iterator.next()
            iterator.remove()
            val unionedTransforms: MutableList<StreamTransformation<Row>> = ArrayList()
            unionedTransforms.add(base.transformation)
            val var3: Array<DataStream<Row>> = dataStreams.toTypedArray()
            val var4: Int = dataStreams.size

            for (var5 in 0 until var4) {
                val newStream: DataStream<Row> = var3[var5]
                require(base.type == newStream.type) { "Cannot union streams of different types: " + base.type + " and " + newStream.type }
                unionedTransforms.add(newStream.transformation)
            }
            DataStream(base.executionEnvironment, UnionTransformation<Row>(unionedTransforms))
        }

        val (inputMetadata, inputDS) = FlinkStream(MetaData(tables), stream)

        val inputTypeInfo = inputDS.type as RowTypeInfo
        val tableNameIndex = inputTypeInfo.getFieldIndex("tableName")
        if (tableNameIndex == -1) {
            throw IllegalArgumentException("No tableName field in dataStream")
        }

        val modelIDIndex = inputTypeInfo.getFieldIndex("modelID")
        if (modelIDIndex == -1) {
            throw IllegalArgumentException("No modelID field in dataStream")
        }
        // 获取functor的配置，dataflow的runlet只有一个dataflow的算子，所以直接取第一个functor的配置即可。
        val functorConfig = runlet.getDataFlowFunctor()
        val defaultTimes = functorConfig.properties["timeScopes"]
        val defaultResources = functorConfig.properties["resources"]
        val objectMapper1 = ObjectMapper().registerKotlinModule()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
        val modelTimesStr = objectMapper1.writeValueAsString(defaultTimes)
        val modelResourcesStr = objectMapper1.writeValueAsString(defaultResources)
        val runletName = runlet.name

        val streamOperator = inputDS.connect(missionStream.broadcast(wttRulesM))
            .process(object : BroadcastProcessFunction<Row, ObjectNode, WTTCollectorVo>() {

                private val logger = LoggerFactory.getLogger(WTTFrontSystem::class.java)
                private lateinit var objectMapper: ObjectMapper

                override fun open(parameters: Configuration) {
                    objectMapper = ObjectMapper().registerKotlinModule().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                }

                override fun processElement(value: Row, ctx: ReadOnlyContext, out: Collector<WTTCollectorVo>) {
                    try {
                        // 获取到任务规则列表
                        val tableName = value.getField(0) as String
                        val rowModelID = value.getField(1) as String
                        val missionIDs = value.getField(2) as String
                        val tableDataString = value.getField(3) as String
                        val streamName = value.getField(4) as String
                        val calculateRow = value.getField(5) as Row
                        val recallDescribe = value.getField(6) as String

                        logger.info("======tableColumnsM=======:$tableColumnsM")
                        logger.info("======streamName=======:$streamName")
                        val columnList = tableColumnsM[streamName] ?: return
                        logger.info("======columns=======:$columnList")
                        val wttRules = ctx.getBroadcastState(wttRulesM)
                        val missionIDList = missionIDs.split(",")
                        val fieldValueMap = mutableMapOf<String, String>()
                        val resultStr = RowUtil.toTableData(calculateRow)
                        val rowValues = resultStr.split("|++|")
                        logger.info("======columns size=======:${columnList.size}")
                        logger.info("======calculateRow size=======:${calculateRow.arity}")
                        for (i in columnList.indices) {
                            logger.info("======$i====${columnList[i]}======:${rowValues[i]}")
                            fieldValueMap[columnList[i]] = rowValues[i].toString()
                        }
                        val defaultTimeArray = objectMapper.readValue(modelTimesStr, ArrayNode::class.java)
                        val defaultResourceArray = objectMapper.readValue(modelResourcesStr, ArrayNode::class.java)
                        val defaultWttCondition = WTTCondition(defaultTimeArray, defaultResourceArray)
                        for (missionID in missionIDList) {
                            logger.info("missionID==============$missionID")
                            val condition: WTTCondition = wttRules.get(missionID) ?: defaultWttCondition
                            val metricTypeColumn = condition.tableNameTypeM[streamName] ?: "metricType"
                            val neNameColumn = condition.tableNameNeNameM[streamName] ?: "neName"
                            val metricIdColumn = condition.tableNameIdM[streamName] ?: "metricId"
                            val metricValueColumn = condition.tableNameValueM[streamName] ?: "metricValue"
                            val beginTimeColumn = condition.tableNameBeginTimeM[streamName] ?: "beginTime"
                            val metricTypeIndex = columnList.indexOf(metricTypeColumn)
                            val neNameIndex = columnList.indexOf(neNameColumn)
                            val metricIdIndex = columnList.indexOf(metricIdColumn)
                            val metricValueIndex = columnList.indexOf(metricValueColumn)
                            val beginTimeIndex = columnList.indexOf(beginTimeColumn)
                            if (metricTypeIndex == -1 || neNameIndex == -1 || metricIdIndex == -1 || metricValueIndex == -1 || beginTimeIndex == -1) {
                                throw IllegalArgumentException("properties column does not exists.")
                            }
                            val metricType = fieldValueMap[metricTypeColumn] ?: ""
                            val neName = fieldValueMap[neNameColumn] ?: ""
                            var metricId = fieldValueMap[metricIdColumn] ?: ""
                            //logger.info("==metricValue============${fieldValueMap[metricValueColumn]}")
                            //logger.info("==metricValueDouble============${fieldValueMap[metricValueColumn]!!.toDouble()}")
                            val metricValue = if (metricId == WTTId.LTEX2ReportInterfaceState.id || metricId == WTTId.IMSX2ReportInterfaceState.id
                                || metricId == WTTId.X3VoiceInterfaceState.id || metricId == WTTId.LTEX2ReportCount.id
                                || metricId == WTTId.IMSX2ReportCount.id || metricId == WTTId.X3DataCount.id
                                || metricId == WTTId.X3VoiceCount.id || metricId == WTTId.X3VoiceFileCount.id) {
                                fieldValueMap[metricValueColumn]!!.toDouble()
                            } else {
                                0.0
                            }
                            val beginTime = fieldValueMap[beginTimeColumn]!!
                            if (metricId == WTTId.LTEX2ReportInterfaceState.id) {
                                metricId = WTTId.IMSX2ReportInterfaceState.id
                            }
                            if (metricId == WTTId.LTEX2ReportCount.id) {
                                metricId = WTTId.IMSX2ReportCount.id
                            }
                            val timeNoSet = condition.timeNoSet
                            for (timeNo in timeNoSet) {
                                out.collect(
                                    WTTCollectorVo(
                                        tableName,
                                        rowModelID,
                                        missionID,
                                        tableDataString,
                                        metricType,
                                        neName,
                                        metricId,
                                        metricValue,
                                        beginTime,
                                        recallDescribe,
                                        condition,
                                        timeNo
                                    )
                                )
                            }
                        }
                    } catch (e: Exception) {
                        logger.error(ExceptionUtils.getStackTrace(e))
                    }
                }

                private fun addInOutAreaRule(missionID: String, wttCondition: WTTCondition, ctx: Context) {
                    val inOutRules = ctx.getBroadcastState(wttRulesM)
                    inOutRules.put(missionID, wttCondition)
                }

                private fun deleteInOutAreaRule(missionID: String, ctx: Context) {
                    val inOutRules = ctx.getBroadcastState(wttRulesM)
                    inOutRules.remove(missionID)
                }

                override fun processBroadcastElement(value: ObjectNode, ctx: Context, out: Collector<WTTCollectorVo>) {
                    try {
                        val objectMapper = ObjectMapper().registerKotlinModule()
                            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                        val modelMission = objectMapper.convertValue(value, ModelMessageOfMission::class.java)
                        when (modelMission.option) {
                            "add" -> {
                                modelMission.runlets.find { it.name == runletName }?.apply {
                                    val functor = this.functors[0]
                                    if (functor.functor == "wttfunctor") {
                                        val condition = objectMapper.convertValue(functor.properties, ObjectNode::class.java)
                                        val times = condition["timeScopes"] as ArrayNode
                                        val resources = condition["resources"] as ArrayNode
                                        val wttCondition = WTTCondition(times, resources)
                                        addInOutAreaRule(modelMission.id, wttCondition, ctx)
                                    }
                                }
                            }
                            "delete" -> deleteInOutAreaRule(modelMission.id, ctx)
                        }
                    } catch (e: Exception) {
                        logger.error(ExceptionUtils.getStackTrace(e))
                    }
                }
            })

        val outputDS = streamOperator
            .keyBy("missionID", "metricId", "neName", "timeNo")
            .process(WTTMetricAggregateFunction3())
            .returns(
                RowTypeInfo(
                    arrayOf(
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        RowTypeInfo(
                            arrayOf(Types.STRING, Types.STRING, Types.STRING),
                            arrayOf("metricZWDesc", "alarmStr", "dataBeginTime")
                        ),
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
        /*.union(streamOperator
                .keyBy("missionID", "metricId")
                .process(WTTMetricAggregateFunction())
                .returns(
                    RowTypeInfo(
                        arrayOf(
                            Types.STRING,
                            Types.STRING,
                            Types.STRING,
                            Types.STRING,
                            Types.STRING,
                            RowTypeInfo(
                                arrayOf(Types.STRING, Types.STRING, Types.STRING),
                                arrayOf("metricZWDesc", "alarmStr", "dataBeginTime")
                            ),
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
            )*/


        return mapOf("wttfunctor" to FlinkStream(inputMetadata, outputDS))
    }
}
