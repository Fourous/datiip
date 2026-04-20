package com.datiip.rt.functor.dataflow.voiceComparison

import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.common.vo.voice.VoiceComparisonPrint
import com.datiip.rt.functor.dataflow.async.http.AbstractHttpAsync
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.core.type.TypeReference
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
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction
import org.apache.flink.types.Either
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.io.Serializable
import java.util.*

/**
 * created by YuKang Hu on 2021/4/24
 */
class VoiceComparisonIdentify(modelID: String, runlet: Runlet) : AbstractHttpAsync<VoiceComparisonIdentify.VoiceComparisonVoiceRule>(modelID, runlet), Serializable {

    data class VoiceComparisonVoiceRule(
        val missionID: String,
        val engine: String,
        val engineUrl: String,
        val indexA: Int,
        val indexB: Int,
        val vps: List<VoiceComparisonPrint>
    )

    init {
        this.ruleDescriptor = MapStateDescriptor("voiceComparisonIdentifyRule", BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(VoiceComparisonVoiceRule::class.java))
    }

    override fun handleBroadcast(): BroadcastProcessFunction<Row, ObjectNode, Row> {
        val thisModelID = modelID
        val thisColumns = columns
        val runletName = runlet.name
        val functor = runlet.functors[0]
        val properties = functor["properties"]
        val defaultEngine = (properties["userId"] as TextNode).textValue()
        // 语音引擎地址配置
        val engineUrlM = (properties["engineUrlM"] as ArrayNode).map {
            (it.get("userId") as TextNode).textValue() to (it.get("url") as TextNode).textValue()
        }.toMap()

        val defaultEngineUrl = engineUrlM[defaultEngine]
            ?: "http://192.168.23.35:10012/compareObjectById"
        val columnA = (properties["voiceColumnKeyA"] as TextNode).textValue()
        val columnB = (properties["voiceColumnKeyB"] as TextNode).textValue()
        val indexA = thisColumns.indexOf(columnA)
        val indexB = thisColumns.indexOf(columnB)
        if (indexA == -1) throw IllegalArgumentException("call list target column $columnA does not exist.")
        if (indexB == -1) throw IllegalArgumentException("call list target column $columnB does not exist.")
        val defaultScore = (properties["score"] as TextNode).textValue().toFloat()
        return object : BroadcastProcessFunction<Row, ObjectNode, Row>() {

            private val logger = LoggerFactory.getLogger(VoiceComparisonIdentify::class.java)

            override fun processElement(value: Row, ctx: ReadOnlyContext, out: Collector<Row>) {
                val streamData = RowTypeInfos.parse(value)
                val tableName = streamData.tableName
                val rowModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
                val missionID = streamData.missionID
                val tableDataString = streamData.tableData
                val resultTableName = streamData.resultTableName
                val resultData = streamData.resultData
                val tableData = RowUtil.fromTableData(tableDataString)
                val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData
                val result = Row(8)
                result.setField(0, tableName)
                result.setField(1, rowModelID)
                result.setField(2, missionID)
                result.setField(3, tableDataString)
                result.setField(4, "voiceComparisonIdentify")
                result.setField(5, Either.Left.of<Row, VoiceComparisonVoiceRule>(calculateRow))
                result.setField(6, true)
                result.setField(7, 3)
                out.collect(result)
            }

            override fun processBroadcastElement(value: ObjectNode, ctx: Context, out: Collector<Row>) {
                try {
                    val objectMapper = ObjectMapper().registerKotlinModule()
                        .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    val modelMission = objectMapper.convertValue(value, ModelMessageOfMission::class.java)
                    when (modelMission.option) {
                        "add" -> {
                            modelMission.runlets.find { it.name == runletName }?.apply {
                                functors.firstOrNull {
                                    it.functor == "voiceComparisonIdentify"
                                }?.apply {
                                    val engine = (this.properties["userId"] as String?) ?: defaultEngine
                                    val engineUrl = engineUrlM[engine] ?: defaultEngineUrl
                                    val vps = objectMapper.convertValue<List<VoiceComparisonPrint>>(this.properties["vps"], object : TypeReference<List<VoiceComparisonPrint>>() {})
                                    vps.forEach {
                                        if (it.score == null) {
                                            it.score = defaultScore
                                        }
                                    }
                                    val result = Row(8)
                                    result.setField(0, "")
                                    result.setField(1, modelMission.modelID)
                                    result.setField(2, modelMission.id)
                                    result.setField(3, "")
                                    result.setField(4, modelMission.option)
                                    result.setField(5, Either.Right.of<Row, VoiceComparisonVoiceRule>(VoiceComparisonVoiceRule(modelMission.id, engine, "$engineUrl?userId=$engine", indexA, indexB, vps)))
                                    result.setField(6, false)
                                    result.setField(7, 3)
                                    out.collect(result)
                                }
                            }
                        }
                        "delete" -> {
                            val result = Row(8)
                            result.setField(0, "")
                            result.setField(1, modelMission.modelID)
                            result.setField(2, modelMission.id)
                            result.setField(3, "")
                            result.setField(4, modelMission.option)
                            result.setField(5, Either.Right.of<Row, VoiceComparisonVoiceRule>(VoiceComparisonVoiceRule(modelMission.id, defaultEngine, "$defaultEngineUrl?userId=$defaultEngine", 0,0, emptyList())))
                            result.setField(6, false)
                            result.setField(7, 3)
                            out.collect(result)
                        }
                    }

                } catch (e: Exception) {
                    logger.error(ExceptionUtils.getStackTrace(e))
                }
            }
        }
    }

    override fun getOutStreamName(): String {
        return "voiceComparisonIdentify"
    }

    override fun getBroadcastTypeInformation(): TypeInformation<VoiceComparisonVoiceRule> {
        return TypeInformation.of(VoiceComparisonVoiceRule::class.java)
    }

    override fun getResultDataRowTypeInfo(): RowTypeInfo {
        val columnNames = columns.toTypedArray()
        val types = arrayOfNulls<TypeInformation<String>>(columnNames.size)
        Arrays.fill(types, Types.STRING)
        return RowTypeInfo(
            types,
            columnNames
        )
    }
}
