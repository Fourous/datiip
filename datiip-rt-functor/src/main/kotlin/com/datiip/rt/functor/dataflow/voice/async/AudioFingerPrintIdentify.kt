package com.datiip.rt.functor.dataflow.voice.async

import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.common.vo.voice.AudioFingerPrint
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
import java.util.Arrays

/**
 * created by Xiao Zeng on 2020/12/14
 */
class AudioFingerPrintIdentify(modelID: String, runlet: Runlet) : AbstractHttpAsync<AudioFingerPrintIdentify.AudioFingerPrintVoiceRule>(modelID, runlet), Serializable {

    data class AudioFingerPrintVoiceRule(
        val missionID: String,
        val index: Int,
        val engine: String,
        val engineUrl: String,
        val voiceUrl: String,
        val modelUrl: String,
        val voicePrintUrl: String,
        val sourceId: String,
        val afps: List<AudioFingerPrint>
    )

    init {
        this.ruleDescriptor = MapStateDescriptor<String, AudioFingerPrintVoiceRule>("audioFingerPrintIdentifyRule", BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(AudioFingerPrintVoiceRule::class.java))
    }

    override fun handleBroadcast(): BroadcastProcessFunction<Row, ObjectNode, Row> {
        val thisModelID = modelID
        val thisColumns = columns
        val runletName = runlet.name
        val functor = runlet.functors[0]
        val properties = functor["properties"]
        val defaultEngine = (properties["engine"] as TextNode).textValue()
        // 语音引擎地址配置
        val engineUrlM = (properties["engineUrlM"] as ArrayNode).map {
            (it.get("name") as TextNode).textValue() to (it.get("url") as TextNode).textValue()
        }.toMap()
        val defaultEngineUrl = engineUrlM[defaultEngine]
            ?: throw IllegalArgumentException("target engine $defaultEngine is not in engineUrlM configuration.")
        // 语音文件地址配置
        val voiceUrlM = (properties["voiceUrlM"] as ArrayNode).map {
            (it.get("name") as TextNode).textValue() to (it.get("url") as TextNode).textValue()
        }.toMap()
        val defaultVoiceUrl = voiceUrlM[defaultEngine]
            ?: throw IllegalArgumentException("target engine $defaultEngine is not in voiceUrlM configuration.")
        // 语音模型地址配置，根据关键字模型ID与引擎代码得到指定的http地址前缀
        val modelUrlM = (properties["modelUrlM"] as ArrayNode).map {
            (it.get("name") as TextNode).textValue() to (it.get("url") as TextNode).textValue()
        }.toMap()
        val defaultModelUrl = modelUrlM[defaultEngine]
            ?: throw IllegalArgumentException("target engine $defaultEngine is not in modelUrlM configuration.")
        // 语音声纹地址配置，根据声纹ID与引擎代码得到指定的http地址前缀
        val voicePrintUrlM = (properties["voicePrintUrlM"] as ArrayNode).map {
            (it.get("name") as TextNode).textValue() to (it.get("url") as TextNode).textValue()
        }.toMap()
        val defaultVoicePrintUrl = voicePrintUrlM[defaultEngine]
            ?: throw IllegalArgumentException("target engine $defaultEngine is not in voicePrintUrlM configuration.")
        val identifyColumn = (properties["column"] as TextNode).textValue()
        val defaultIndex = thisColumns.indexOf(identifyColumn)
        if (defaultIndex == -1) throw IllegalArgumentException("target column $identifyColumn does not exist.")
        val defaultScore = (properties["score"] as TextNode).textValue().toFloat()
        val functorName = (functor["functor"] as TextNode).textValue()
        return object : BroadcastProcessFunction<Row, ObjectNode, Row>() {

            private val logger = LoggerFactory.getLogger(AudioFingerPrintIdentify::class.java)

            override fun processElement(value: Row, ctx: ReadOnlyContext, out: Collector<Row>) {
                val streamData = RowTypeInfos.parse(value)
                val tableName = streamData.tableName
                val rowModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
                val missionIDs = streamData.missionID
                val tableDataString = streamData.tableData
                val resultTableName = streamData.resultTableName
                val resultData = streamData.resultData
                val tableData = RowUtil.fromTableData(tableDataString)
                val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData
                val recallDescribe = streamData.recallDescribe
                val missionIDList = missionIDs.split(",")
                val voiceRule = ctx.getBroadcastState(ruleDescriptor)
                val objectMapper = ObjectMapper().registerKotlinModule().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                for (missionID in missionIDList) {
                    logger.info("missionID$missionID")
                    val audioFingerPrintVoiceRule = voiceRule.get(missionID) ?: return
                    val ruleStr = objectMapper.writeValueAsString(audioFingerPrintVoiceRule)
                    val tag = TsData(runletName, functorName, ruleStr, "", "")
                    val tagStr = tag.toString()
                    val newRecall = if (recallDescribe.isBlank()) {
                        tagStr
                    } else {
                        "$recallDescribe###$tagStr"
                    }
                    val result = Row(10)
                    result.setField(0, tableName)
                    result.setField(1, rowModelID)
                    result.setField(2, missionID)
                    result.setField(3, tableDataString)
                    result.setField(4, "audioFingerPrintIdentify")
                    result.setField(5, Either.Left.of<Row, AudioFingerPrintVoiceRule>(calculateRow))
                    result.setField(6,newRecall)
                    result.setField(7, true)
                    result.setField(8, 0)
                    result.setField(9,audioFingerPrintVoiceRule)
                    out.collect(result)
                }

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
                                    it.functor == "audioFingerPrintIdentify"
                                }?.apply {
                                    val engine = (this.properties["engine"] as String?) ?: defaultEngine
                                    val engineUrl = engineUrlM[engine] ?: defaultEngineUrl
                                    val engineVoiceUrl = voiceUrlM[engine] ?: defaultVoiceUrl
                                    val engineModelUrl = modelUrlM[engine] ?: defaultModelUrl
                                    val engineVoicePrintUrl = voicePrintUrlM[engine] ?: defaultVoicePrintUrl
                                    val sourceId = (this.properties["sourceId"] as String)
                                    val afps = objectMapper.convertValue<List<AudioFingerPrint>>(this.properties["afps"], object : TypeReference<List<AudioFingerPrint>>() {})
                                    afps.forEach {
                                        if (it.threshold == null) {
                                            it.threshold = defaultScore
                                        }
                                    }
                                    val audioFingerPrintVoiceRule = AudioFingerPrintVoiceRule(modelMission.id, defaultIndex, engine, engineUrl, engineVoiceUrl, engineModelUrl, engineVoicePrintUrl, sourceId, afps)
                                    addAudioFingerPrintVoiceRule(modelMission.id,audioFingerPrintVoiceRule,ctx)
                                }
                            }
                        }
                        "delete" -> {
                            deleteAudioFingerPrintVoiceRule(modelMission.id,ctx)
                        }
                    }

                } catch (e: Exception) {
                    logger.error(ExceptionUtils.getStackTrace(e))
                }
            }

            private fun deleteAudioFingerPrintVoiceRule(missionID:  String, ctx: Context) {
                val broadcastState = ctx.getBroadcastState(ruleDescriptor)
                broadcastState.remove(missionID)
            }

            private fun addAudioFingerPrintVoiceRule(missionID: String, audioFingerPrintVoiceRule: AudioFingerPrintVoiceRule, ctx: Context) {
                val addAudioFingerRule = ctx.getBroadcastState(ruleDescriptor)
                addAudioFingerRule.put(missionID,audioFingerPrintVoiceRule)
            }
        }
    }

    override fun getOutStreamName(): String {
        return "audioFingerPrintIdentify"
    }

    override fun getBroadcastTypeInformation(): TypeInformation<AudioFingerPrintVoiceRule> {
        return TypeInformation.of(AudioFingerPrintVoiceRule::class.java)
    }

    override fun getResultDataRowTypeInfo(): RowTypeInfo {
        val columnNames = (columns + listOf("opid", "engine", "version", "sourceId", "taskId", "afp", "audioFingerPrintIdentify")).toTypedArray()
        val types = arrayOfNulls<TypeInformation<String>>(columnNames.size)
        Arrays.fill(types, Types.STRING)
        return RowTypeInfo(
            types,
            columnNames
        )
    }
}
