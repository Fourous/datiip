package com.datiip.rt.functor.dataflow.voice_v3.vpi

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.common.vo.voice.AudioFingerPrint
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.dataflow.async.AsyncFunctionFactory
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.core.type.TypeReference
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.apache.flink.api.common.state.MapStateDescriptor
import org.apache.flink.api.common.typeinfo.BasicTypeInfo
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.streaming.api.datastream.AsyncDataStream
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction
import org.apache.flink.types.Either
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.io.Serializable
import java.util.*
import java.util.concurrent.TimeUnit

/**
 * @ClassName VoiceSplitCorrelation
 * @Description
 * @Author huyukang
 * @Date 2021/12/28  9:23
 **/
class VoicePrintIdentify(val modelID: String, val runlet: Runlet) : DataflowFunctor, Serializable {
    /**
     * 由子类初始化，根据实际需求定义
     */
    lateinit var columns: List<String>

    lateinit var ruleDescriptor: MapStateDescriptor<String, VoicePrintIdentifyRule>

    init {
        this.ruleDescriptor = MapStateDescriptor<String, VoicePrintIdentifyRule>("voicePrintIdentify", BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(VoicePrintIdentifyRule::class.java))
    }

    override fun invoke(inputStreams: Map<String, Map<String, FlinkStream<Row>>>, missionStream: DataStream<ObjectNode>): Map<String, FlinkStream<Row>> {
        // 只能接收一个输入流
        val depends = runlet.depends
        if (depends.size != 1) {
            throw IllegalArgumentException("async functor can only have one depend.")
        }
        val (dataflowName, streamName) = depends[0]
        val inFlinkStream = inputStreams[dataflowName]?.get(streamName)
            ?: throw IllegalArgumentException("Input stream not found")

        val inputTypeInfo = inFlinkStream.dataStream.type as RowTypeInfo
        // 不包含resultData一定是输入算子，如果是输入算子则使用tableData进行计算，否则使用resultData进行计算
        val resultDataIndex = inputTypeInfo.getFieldIndex("resultData")
        columns = if (resultDataIndex == -1) {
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

        val outColumns = columns.toTypedArray()
        val types = arrayOfNulls<TypeInformation<String>>(outColumns.size)
        Arrays.fill(types, Types.STRING)
        val dataTypes = RowTypeInfo(
            types,
            outColumns
        )

        val functor = runlet.functors[0]
        val properties = functor["properties"]
        val timeOut = (properties["timeOut"] as TextNode?)?.textValue()?.toLong() ?: 10
        val timeUnitString = (properties["timeUnit"] as TextNode?)?.textValue() ?: TimeUnit.MINUTES.name
        val capacity = (properties["capacity"] as TextNode?)?.textValue()?.toInt() ?: 200
        val timeUnit = TimeUnit.valueOf(timeUnitString)
        val functorName = (functor["functor"] as TextNode).textValue()

        val asyncFunction = AsyncFunctionFactory.getHttpAsync(functorName)

        val thisModelID = modelID
        val thisColumns = columns
        val runletName = runlet.name
        println("================================ runlet=  $runlet")
        println("================================ runletName=" + runlet.name)

        //获取引擎名称
        val defaultEngine = (properties["engine"] as TextNode).textValue()

        // 语音引擎地址配置
        val engineUrlM = (properties["engineUrlM"] as ArrayNode).map {
            (it.get("name") as TextNode).textValue() to (it.get("url") as TextNode).textValue()
        }.toMap()
        val defaultApiUrl = engineUrlM[defaultEngine]
            ?: throw IllegalArgumentException("target engine $defaultEngine is not in engineUrlM configuration.")

        val defaultVoiceUrl = (properties["voiceUrl"] as TextNode).textValue()
            ?: throw IllegalArgumentException("target voiceUrl is not in configuration.")
        //字段1的名称
        val identifyColumn1 = (properties["column1"] as TextNode).textValue()
        val defaultIndex1 = thisColumns.indexOf(identifyColumn1)
        if (defaultIndex1 == -1) throw IllegalArgumentException("target column $identifyColumn1 does not exist.")
        //字段2的名称
        val identifyColumn2 = (properties["column2"] as TextNode).textValue()
        val defaultIndex2 = thisColumns.indexOf(identifyColumn2)
        if (defaultIndex2 == -1) throw IllegalArgumentException("target column $identifyColumn2 does not exist.")

        //val opid = (properties["opid"] as TextNode).textValue()
        val defaultScore = (properties["score"] as TextNode).textValue().toFloat()

        //val params = AfpParams(modelID, functorName, defaultScore, defaultIndex1, defaultIndex2, defaultEngine, defaultApiUrl, defaultVoiceUrl, runletName, ruleDescriptor)

        val broadcastDataStream = inFlinkStream.dataStream.connect(missionStream.broadcast(ruleDescriptor))
            .process(object : BroadcastProcessFunction<Row, ObjectNode, Row>() {

                val ruleDescriptor = MapStateDescriptor<String, VoicePrintIdentifyRule>("voicePrintIdentify", BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(VoicePrintIdentifyRule::class.java))
                val logger = LoggerFactory.getLogger(VoicePrintIdentify::class.java)

                override fun processElement(value: Row, ctx: ReadOnlyContext, out: Collector<Row>) {
                    logger.info("processElement value=$value")
                    val streamData = RowTypeInfos.parse(value)
                    val tableName = streamData.tableName
                    val rowModelID = streamData.modelID
                    val missionIDs = streamData.missionID
                    val tableDataString = streamData.tableData
                    val resultTableName = streamData.resultTableName
                    val resultData = streamData.resultData
                    val tableData = RowUtil.fromTableData(tableDataString)
                    val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData
                    logger.info("processElement rowValue=$calculateRow")
                    val recallDescribe = streamData.recallDescribe
                    val missionIDList = missionIDs.split(",")
                    val voiceRule = ctx.getBroadcastState(this.ruleDescriptor)
                    val objectMapper = ObjectMapper().registerKotlinModule().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    logger.info("processElement missionID=$missionIDList")
                    for (missionID in missionIDList) {
                        //logger.info("missionID$missionID")
                        val audioFingerPrintVoiceRule = voiceRule.get(missionID) ?: return
                        logger.info("processElement voicePrintIdentify=$audioFingerPrintVoiceRule")

                        val ruleStr = objectMapper.writeValueAsString(audioFingerPrintVoiceRule)
                        val tag = TsData(audioFingerPrintVoiceRule.runletName, audioFingerPrintVoiceRule.functorName, ruleStr, "", "")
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
                        result.setField(5, Either.Left.of<Row, VoicePrintIdentifyRule>(calculateRow))
                        result.setField(6, newRecall)
                        result.setField(7, true)
                        result.setField(8, 0)
                        result.setField(9, audioFingerPrintVoiceRule)
                        out.collect(result)
                    }

                }

                override fun processBroadcastElement(value: ObjectNode, ctx: Context, out: Collector<Row>) {
                    logger.info("===========================================================")
                    logger.info("processBroadcastElement value=$value")
                    logger.info("===========================================================")
                    try {
                        val objectMapper = ObjectMapper().registerKotlinModule()
                            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                        val modelMission = objectMapper.convertValue(value, ModelMessageOfMission::class.java)
                        when (modelMission.option) {
                            "add" -> {
                                modelMission.runlets.find {
                                    it.name == "vpi-runlet"
                                }?.apply {
                                    functors.firstOrNull() {
                                        it.functor == "voicePrintIdentify"
                                    }?.apply {
                                        //val sourceId = (this.properties["sourceId"] as String)
                                        val afps = objectMapper.convertValue<List<AudioFingerPrint>>(this.properties["afps"], object : TypeReference<List<AudioFingerPrint>>() {})
                                        afps.forEach {
                                            if (it.threshold == null) {
                                                it.threshold = 80.0f
                                            }
                                        }
                                        val columnIndex1 : Int = this.properties["columnIndex1"] as Int
                                        val columnIndex2 = this.properties["columnIndex2"] as Int
                                        val engine = this.properties["engine"] as String
                                        val apiUrl = this.properties["apiUrl"] as String
                                        val voiceUrl: String = this.properties["voiceUrl"] as String
                                        val engineServiceIds:String = this.properties["engineServiceIds"] as String
                                        val audioFingerPrintVoiceRule = VoicePrintIdentifyRule(
                                            modelMission.id,
                                            "vpi-runlet",
                                            "voicePrintIdentify",
                                            engineServiceIds,
                                            columnIndex1,
                                            columnIndex2,
                                            engine,
                                            apiUrl,
                                            voiceUrl,
                                            afps)
                                        addAudioFingerPrintVoiceRule(modelMission.id, audioFingerPrintVoiceRule, ctx)
                                    }
                                }
                            }
                            "delete" -> {
                                deleteAudioFingerPrintVoiceRule(modelMission.id, ctx)
                            }
                        }
                    } catch (e: Exception) {
                        //logger.error(ExceptionUtils.getStackTrace(e))
                        e.printStackTrace()
                    }
                }

                private fun deleteAudioFingerPrintVoiceRule(missionID: String, ctx: Context) {
                    val broadcastState = ctx.getBroadcastState(this.ruleDescriptor)
                    broadcastState.remove(missionID)
                }

                private fun addAudioFingerPrintVoiceRule(missionID: String, audioFingerPrintVoiceRule: VoicePrintIdentifyRule, ctx: Context) {
                    val addAudioFingerRule = ctx.getBroadcastState(this.ruleDescriptor)
                    addAudioFingerRule.put(missionID, audioFingerPrintVoiceRule)
                    logger.info("===========================================================")
                    logger.info("VoicePrintIdentify missionID=" + missionID + " VoicePrintIdentify=" + audioFingerPrintVoiceRule)
                    logger.info("===========================================================")
                }
            },
                RowTypeInfo(
                    arrayOf(
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.EITHER(dataTypes, getBroadcastTypeInformation()),
                        Types.STRING,
                        Types.BOOLEAN,
                        Types.INT,
                        getBroadcastTypeInformation()
                    ),
                    arrayOf(
                        "tableName",
                        "modelID",
                        "missionID",
                        "tableData",
                        "resultTableName",
                        "resultData",
                        "recallDescribe",
                        "isData",
                        "retry",
                        "TRule"
                    )
                )
            ).name("VoicePrintIdentify")
        val outDataStream = AsyncDataStream.unorderedWait(broadcastDataStream, asyncFunction, timeOut, timeUnit, capacity)
            .name(runlet.name)
            .returns(
                RowTypeInfo(
                    arrayOf(
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        getResultDataRowTypeInfo(),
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
        return mapOf(getOutStreamName() to FlinkStream(inFlinkStream.metadata, outDataStream))
    }


    fun getOutStreamName(): String {
        return "voicePrintIdentify"
    }

    fun getBroadcastTypeInformation(): TypeInformation<VoicePrintIdentifyRule> {
        return TypeInformation.of(VoicePrintIdentifyRule::class.java)
    }

    fun getResultDataRowTypeInfo(): RowTypeInfo {
        val columnNames = (columns + listOf("opid", "engine", "version", "sourceId", "taskId", "afp", "voicePrintIdentify")).toTypedArray()
        val types = arrayOfNulls<TypeInformation<String>>(columnNames.size)
        Arrays.fill(types, Types.STRING)
        return RowTypeInfo(
            types,
            columnNames
        )
    }
}
