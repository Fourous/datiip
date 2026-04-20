package com.datiip.rt.functor.dataflow.voice2.searchKeywords

import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.common.vo.voice.InLidKws
import com.datiip.rt.functor.dataflow.voice2.AbstractHttpAsyncNew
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
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.*

/**
 * @ClassName SearchKeywords
 * @Description
 * @Author huyukang
 * @Date 2021/8/30  17:01
 **/

class SearchKeywords(modelID: String, runlet: Runlet) : AbstractHttpAsyncNew<SearchKeywords.SearchKeywordsVoiceRule>(modelID, runlet) {

    data class SearchKeywordsVoiceRule(
        //从数据流中得到 voiceID 在Row中的位置
        val index: Int,
        val engine: String,
        val engineUrl: String,
        val voiceUrl: String,
        val keywords: List<String>//“+”表示词之间与关系，词组之间为或关系 如:"你好+再见","微信" 含义: (你好&&再见)||(微信)
    )

    init {
        this.ruleDescriptor = MapStateDescriptor<String, SearchKeywordsVoiceRule>("searchKeywordsVoiceRule", BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(SearchKeywordsVoiceRule::class.java))
    }

    override fun handleBroadcast(): BroadcastProcessFunction<Row, ObjectNode, Row> {
        val thisModelID = modelID
        val thisColumns = columns
        val runletName = runlet.name
        val functor = runlet.functors[0]
        val properties = functor["properties"]
        val functorName = (functor["functor"] as TextNode).textValue()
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
        return object : BroadcastProcessFunction<Row, ObjectNode, Row>() {

            private val logger = LoggerFactory.getLogger(SearchKeywords::class.java)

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
                val recallDescribe = streamData.recallDescribe
                val tag = TsData(runletName, functorName, "functor--", "", "")
                val tagStr = tag.toString()
                val newRecall = if (recallDescribe.isBlank()) {
                    tagStr
                } else {
                    "$recallDescribe###$tagStr"
                }
                val result = Row(8)
                result.setField(0, tableName)
                result.setField(1, rowModelID)
                result.setField(2, missionID)
                result.setField(3, tableDataString)
                result.setField(4, functorName)
                result.setField(5, calculateRow)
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
                                    it.functor == functorName
                                }?.apply {
                                    val engine = (this.properties["engine"] as String?) ?: defaultEngine
                                    val engineUrl = engineUrlM[engine] ?: defaultEngineUrl
                                    val engineVoiceUrl = voiceUrlM[engine] ?: defaultVoiceUrl
                                    val engineModelUrl = modelUrlM[engine] ?: defaultModelUrl
                                    val engineVoicePrintUrl = voicePrintUrlM[engine] ?: defaultVoicePrintUrl
                                    val sourceId = (this.properties["sourceId"] as String)
                                    val inLidKws = objectMapper.convertValue<List<InLidKws>>(this.properties["inLidKws"], object : TypeReference<List<InLidKws>>() {})
                                    inLidKws.forEach {
                                        if (it.threshold == null) {
                                            it.threshold = defaultScore
                                        }
                                    }



                                }
                            }
                        }
                        "delete" -> {


                        }
                    }

                } catch (e: Exception) {
                    logger.error(ExceptionUtils.getStackTrace(e))
                }
            }
        }
    }

    override fun getOutStreamName(): String {
        return ""
    }

    override fun getBroadcastTypeInformation(): TypeInformation<SearchKeywordsVoiceRule> {
        return TypeInformation.of(SearchKeywordsVoiceRule::class.java)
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
