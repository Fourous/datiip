package com.datiip.rt.functor.dataflow.voiceAudioFinger

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.dataflow.async.AsyncFunctionFactory
import com.datiip.rt.functor.dataflow.voiceComparison.TimeAndCountTrigger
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
import org.apache.flink.streaming.api.datastream.AsyncDataStream
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction
import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.types.Either
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.*
import java.util.concurrent.TimeUnit

/**
 * created by YuKang Hu on 2021/5/20
 */
class AudioFingerWindowFunctor (val modelID: String, val runlet: Runlet) : DataflowFunctor {
    private val logger = LoggerFactory.getLogger(AudioFingerWindowFunctor::class.java)

    companion object{
        val ruleDescriptor = MapStateDescriptor("voiceAudioFingerRule", BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(AudioFingerRule::class.java))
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

        //回溯标签字段
        val recallColumn = "recallTagColumn"
        val newColumns = columns.toMutableList()
        if(!newColumns.contains(recallColumn)){
            newColumns.add(recallColumn)
        }
        //标签字段在流中的下标
        val recallIndex = newColumns.indexOf(recallColumn)
        val outColumns = newColumns.toTypedArray()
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

        //默认engine
        val defaultEngine = (properties["userId"] as TextNode).textValue()
        // 语音引擎地址配置,配置多个 engine-->url,提任务时mission只需要指定engine即可
        val engineUrlM = (properties["engineUrlM"] as ArrayNode).map {
            (it.get("userId") as TextNode).textValue() to (it.get("url") as TextNode).textValue()
        }.toMap()
        val engineUrlConf = ApplicationConfig.engineUrl
        val defaultEngineUrl = engineUrlM[defaultEngine]
            ?: engineUrlConf
        //根据资源的字段选取 voiceKeyA voiceKeyB字段
        val keyA = ApplicationConfig.voiceKeyA
        val keyB = ApplicationConfig.voiceKeyB
        val indexA = columns.indexOf(keyA)
        val indexB = columns.indexOf(keyB)
        logger.info("columns:$columns")
        logger.info("voicekeya indexA:$indexA")
        logger.info("voicekeyb indexB:$indexB")
        if (indexA == -1) throw IllegalArgumentException("call list target column 'voicekeya' does not exist.")
        if (indexB == -1) throw IllegalArgumentException("call list target column 'voicekeyb' does not exist.")
        val defaultScore = (properties["score"] as TextNode).textValue().toFloat()
        val functorName = (functor["functor"] as TextNode).textValue()
        logger.info("timeOut:$timeOut")
        logger.info("timeUnit:$timeUnit")
        logger.info("capacity:$capacity")
        logger.info("defaultEngine userId:$defaultEngine")
        logger.info("defaultEngineUrl engineUrlM:$engineUrlM")
        logger.info("defaultScore score:$defaultScore")
        logger.info("functor name:$functorName")
        val asyncFunction = AsyncFunctionFactory.getHttpCacheAsync(functorName)
        logger.info("asyncFunction:$asyncFunction")
        val runletName = runlet.name
        val thisModelID = modelID
        logger.info("runletName:$runletName")
        logger.info("modelID:$modelID")
        val broadcastDataStream = inFlinkStream.dataStream
            .connect(missionStream.broadcast(ruleDescriptor))
            .process(object : BroadcastProcessFunction<Row, ObjectNode, Row>(){
                private val logger = LoggerFactory.getLogger(AudioFingerWindowFunctor::class.java)

                override fun processElement(value: Row, ctx: ReadOnlyContext, out: Collector<Row>) {
                    val objectMapper = ObjectMapper().registerKotlinModule().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    val streamData = RowTypeInfos.parse(value)
                    val tableName = streamData.tableName
                    val rowModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
                    val missionIDs = streamData.missionID
                    val tableDataString = streamData.tableData
                    val resultTableName = streamData.resultTableName
                    val resultData = streamData.resultData
                    val tableData = RowUtil.fromTableData(tableDataString)
                    val calculateRow = if (resultTableName.isNotEmpty()) resultData else tableData
                    logger.info("origin row:$value")
                    logger.info("calculateRow:$calculateRow")
                    val missionIDList = missionIDs.split(",")
                    val voiceRule = ctx.getBroadcastState(ruleDescriptor)
                    for (missionID in missionIDList) {
                        logger.info("missionID$missionID")
                        val voiceComparisonVoiceRule = voiceRule.get(missionID) ?: return
                        val ruleStr = objectMapper.writeValueAsString(voiceComparisonVoiceRule)
                        val tag = TsData(runletName, functorName, ruleStr, "", "")
                        val tagStr = tag.toString()
                        val resultStr = RowUtil.toTableData(calculateRow)
                        val rowValues = resultStr.split("|++|")
                        val rowV = if(columns.size != newColumns.size){
                            val row = Row(calculateRow.arity + 1)
                            for (i in columns.indices) {
                                row.setField(i, rowValues[i].toString())
                            }
                            row.setField(recallIndex,tagStr)
                            row
                        }else{
                            val row = Row(calculateRow.arity)
                            val recallStr = calculateRow.getField(recallIndex) as String
                            for (i in columns.indices) {
                                row.setField(i, rowValues[i].toString())
                            }
                            row.setField(recallIndex, "$recallStr###$tagStr")
                            row
                        }

                        val result = Row(9)
                        result.setField(0, tableName)
                        result.setField(1, rowModelID)
                        result.setField(2, missionID)
                        result.setField(3, tableDataString)
                        result.setField(4, "audioFingerWindowFunctor")
                        result.setField(5, Either.Left.of<Row, AudioFingerRule>(rowV))
                        result.setField(6, true)
                        result.setField(7, 0)
                        result.setField(8,voiceComparisonVoiceRule)
                        logger.info("row result:$result")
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
                                        it.functor == "audioFingerWindowFunctor"
                                    }?.apply {
                                        val engineID = this.properties["userId"] as String?
                                        val engine = if(engineID.isNullOrBlank()){defaultEngine}else{engineID}
                                        val engineUrl = engineUrlM[engine] ?: defaultEngineUrl
                                        logger.info("add mission userId:$engine")
                                        logger.info("add mission engineUrl:$engineUrl")
                                        val afps = objectMapper.convertValue<List<AudioFingerPrint>>(this.properties["afps"], object : TypeReference<List<AudioFingerPrint>>() {})
                                        afps.forEach {
                                            if (it.score == null) {
                                                it.score = defaultScore
                                            }
                                        }
                                        logger.info("add mission afps object:$afps")
                                        addVoiceComparisonRule(modelMission.id,AudioFingerRule(modelMission.id, engine, "$engineUrl?async=false&userId=$engine", indexA, indexB, afps),ctx)
                                    }
                                }
                            }
                            "delete" -> {
                                deleteVoiceComparisonRule(modelMission.id,ctx)
                            }
                        }

                    } catch (e: Exception) {
                        logger.error(ExceptionUtils.getStackTrace(e))
                    }
                }

                private fun addVoiceComparisonRule(missionID: String, voiceComparisonVoiceRule: AudioFingerRule, ctx: Context) {
                    val addVoiceRule = ctx.getBroadcastState(ruleDescriptor)
                    addVoiceRule.put(missionID,voiceComparisonVoiceRule)
                }

                private fun deleteVoiceComparisonRule(missionID: String, ctx: Context) {
                    val voiceBroadcastState = ctx.getBroadcastState(ruleDescriptor)
                    voiceBroadcastState.remove(missionID)
                }
            }, RowTypeInfo(
                arrayOf(
                    Types.STRING,
                    Types.STRING,
                    Types.STRING,
                    Types.STRING,
                    Types.STRING,
                    Types.EITHER(dataTypes, TypeInformation.of(AudioFingerRule::class.java)),
                    Types.BOOLEAN,
                    Types.INT,
                    TypeInformation.of(AudioFingerRule::class.java)
                ),
                arrayOf(
                    "tableName",
                    "modelID",
                    "missionID",
                    "tableData",
                    "resultTableName",
                    "resultData",
                    "isData",
                    "retry",
                    "audioFingerRule"
                )
            )).name("VoiceAddRowAndMissionID")
            .timeWindowAll(Time.of(timeOut,timeUnit))
            .trigger(TimeAndCountTrigger())
            .process(object : ProcessAllWindowFunction<Row, List<Row>, TimeWindow>(){
                private val logger = LoggerFactory.getLogger(AudioFingerWindowFunctor::class.java)
                override fun process(ctx: Context, iter: MutableIterable<Row>, out: Collector<List<Row>>) {
                    logger.info("window rows:$iter")
                    out.collect(iter.toList())
                }
            })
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
        logger.info("outDataStream:$outDataStream")
        return mapOf("audioFingerWindowFunctor" to FlinkStream(inFlinkStream.metadata, outDataStream))
    }
}
