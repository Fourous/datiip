package com.datiip.rt.functor.dataflow.voice.sync

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.common.vo.voice.MonitorTarget
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.core.type.TypeReference
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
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
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.Arrays

/**
 * created by Xiao Zeng on 2020/12/23
 */
class VoiceTargetFilter(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    data class VoiceTargetFilterRule(
        val missionID: String,
        val sourceId: String,
        val targets: List<MonitorTarget>
    )

    companion object {

        val ruleDescriptor = MapStateDescriptor<String, VoiceTargetFilterRule>("voiceTargetFilterRule", BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(VoiceTargetFilterRule::class.java))
    }

    override fun invoke(inputStreams: Map<String, Map<String, FlinkStream<Row>>>, missionStream: DataStream<ObjectNode>): Map<String, FlinkStream<Row>> {
        // 只能接收一个输入流
        val depends = runlet.depends
        if (depends.size != 1) {
            throw IllegalArgumentException("voiceTargetFilter functor can only have one depend.")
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

        val outColumns = arrayOf("sourceId", "taskId", "controlType", "controlValue", "targetValue")
        val types = arrayOfNulls<TypeInformation<String>>(outColumns.size)
        Arrays.fill(types, Types.STRING)
        val dataTypes = RowTypeInfo(
            types,
            outColumns
        )

        val functor = runlet.functors[0]
        val properties = functor["properties"]
        val isdnColumn = (properties["ISDN"] as TextNode).textValue()
        val imsiColumn = (properties["IMSI"] as TextNode).textValue()
        val imeiColumn = (properties["IMEI"] as TextNode).textValue()
        val isdnIndex = columns.indexOf(isdnColumn)
        if (isdnIndex == -1) throw IllegalArgumentException("target column $isdnColumn does not exist.")
        val imsiIndex = columns.indexOf(imsiColumn)
        if (imsiIndex == -1) throw IllegalArgumentException("target column $imsiColumn does not exist.")
        val imeiIndex = columns.indexOf(imeiColumn)
        if (imeiIndex == -1) throw IllegalArgumentException("target column $imeiColumn does not exist.")

        val thisModelID = modelID
        val runletName = runlet.name
        val outDataStream = inFlinkStream.dataStream.connect(missionStream.broadcast(ruleDescriptor))
            .process(object : BroadcastProcessFunction<Row, ObjectNode, Row>() {

                private val logger = LoggerFactory.getLogger(VoiceTargetFilter::class.java)

                private lateinit var objectMapper: ObjectMapper

                override fun open(parameters: Configuration) {
                    objectMapper = ObjectMapper().registerKotlinModule().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                }

                override fun processElement(value: Row, ctx: ReadOnlyContext, out: Collector<Row>) {
                    val streamData = RowTypeInfos.parse(value)
                    val tableName = streamData.tableName
                    val rowModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
                    val tableDataString = streamData.tableData
                    val resultTableName = streamData.resultTableName
                    val resultData = streamData.resultData
                    val tableData = RowUtil.fromTableData(tableDataString)
                    val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData

                    val ruleM = ctx.getBroadcastState(ruleDescriptor)
                    ruleM.immutableEntries().forEach { entry ->
                        val missionID = entry.key
                        val rule = entry.value
                        val sourceId = rule.sourceId
                        val targetList = mutableMapOf<String, MonitorTarget>()
                        rule.targets.forEach {
                            val index = when (it.type) {
                                "ISDN" -> isdnIndex
                                "IMSI" -> imsiIndex
                                "IMEI" -> imeiIndex
                                else -> -1
                            }
                            if (index != -1) {
                                val targetValue = calculateRow.getField(index) as String
                                if (targetValue.contains(it.value)) {
                                    targetList[targetValue] = it
                                }
                            }
                        }
                        targetList.forEach { (k, v) ->
                            val data = Row(5)
                            data.setField(0, sourceId)
                            data.setField(1, v.taskId)
                            data.setField(2, v.type)
                            data.setField(3, v.value)
                            data.setField(4, k)

                            val result = Row(6)
                            result.setField(0, tableName)
                            result.setField(1, rowModelID)
                            result.setField(2, missionID)
                            result.setField(3, tableDataString)
                            result.setField(4, "voiceTargetFilter")
                            result.setField(5, data)
                            out.collect(result)
                        }
                    }
                }

                private fun addMission(voiceTargetFilterRule: VoiceTargetFilterRule, ctx: Context) {
                    val ruleM = ctx.getBroadcastState(ruleDescriptor)
                    ruleM.put(voiceTargetFilterRule.missionID, voiceTargetFilterRule)
                }

                private fun deleteMission(missionID: String, ctx: Context) {
                    val ruleM = ctx.getBroadcastState(ruleDescriptor)
                    ruleM.remove(missionID)
                }

                override fun processBroadcastElement(value: ObjectNode, ctx: Context, out: Collector<Row>) {
                    try {
                        val modelMission = objectMapper.convertValue(value, ModelMessageOfMission::class.java)
                        when (modelMission.option) {
                            "add" -> {
                                modelMission.runlets.find { it.name == runletName }?.apply {
                                    functors.firstOrNull {
                                        it.functor == "voiceTargetFilter"
                                    }?.apply {
                                        val sourceId = (this.properties["sourceId"] as String)
                                        val targets = objectMapper.convertValue<List<MonitorTarget>>(this.properties["targets"], object : TypeReference<List<MonitorTarget>>() {})
                                        addMission(VoiceTargetFilterRule(modelMission.id, sourceId, targets), ctx)
                                    }
                                }
                            }
                            "delete" -> deleteMission(modelMission.id, ctx)
                        }

                    } catch (e: Exception) {
                        logger.error(ExceptionUtils.getStackTrace(e))
                    }
                }
            })
            .name(runlet.name)
            .returns(
                RowTypeInfo(
                    arrayOf(
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        dataTypes
                    ),
                    arrayOf(
                        "tableName",
                        "modelID",
                        "missionID",
                        "tableData",
                        "resultTableName",
                        "resultData"
                    )
                )
            )

        return mapOf("voiceTargetFilter" to FlinkStream(inFlinkStream.metadata, outDataStream))
    }
}
