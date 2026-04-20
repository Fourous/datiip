package com.datiip.rt.functor.dataflow.voice.async

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.common.vo.voice.InLidKws
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.dataflow.async.AsyncFunctionFactory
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
import org.apache.flink.streaming.api.datastream.AsyncDataStream
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction
import org.apache.flink.types.Either
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.io.Serializable
import java.util.Arrays
import java.util.concurrent.TimeUnit

/**
 * created by Xiao Zeng on 2020/12/14
 */
class InLidKwsIdentify(val modelID: String, val runlet: Runlet) : DataflowFunctor,Serializable {

    data class InLidKwsVoiceRule(
        val missionID: String,
        val index: Int,
        val engine: String,
        val engineUrl: String,
        val voiceUrl: String,
        val modelUrl: String,
        val sourceId: String,
        val inLidKws: List<InLidKws>
    )

    companion object{
        var ruleDescriptor = MapStateDescriptor<String, InLidKwsVoiceRule>("inLidKwsIdentifyRule", BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(InLidKwsVoiceRule::class.java))
    }

    constructor():this("", Runlet("","",1, listOf(), listOf(),false,0))

     fun getOutStreamName(): String {
        return "inLidKwsIdentify"
    }

     fun getBroadcastTypeInformation(): TypeInformation<InLidKwsVoiceRule> {
        return TypeInformation.of(InLidKwsVoiceRule::class.java)
    }

    override fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>> {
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
        val identifyColumn = (properties["column"] as TextNode).textValue()
        val defaultIndex = columns.indexOf(identifyColumn)
        if (defaultIndex == -1) throw IllegalArgumentException("target column $identifyColumn does not exist.")
        val defaultScore = (properties["score"] as TextNode).textValue().toFloat()
        val functorName = (functor["functor"] as TextNode).textValue()
        val thisModelID = modelID
        val runletName = runlet.name
        val asyncFunction = AsyncFunctionFactory.getHttpAsync(functorName)
        val broadcastDataStream = inFlinkStream.dataStream.connect(missionStream.broadcast(ruleDescriptor))
            .process(object : BroadcastProcessFunction<Row, ObjectNode, Row>() {

                private val logger = LoggerFactory.getLogger(InLidKwsIdentify::class.java)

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
                    val inkwsRule = ctx.getBroadcastState(ruleDescriptor)
                    val objectMapper = ObjectMapper().registerKotlinModule().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    for (missionID in missionIDList) {
                        logger.info("missionID$missionID")
                        val inLidKwsVoiceRule = inkwsRule.get(missionID) ?: return
                        val ruleStr = objectMapper.writeValueAsString(inLidKwsVoiceRule)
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
                        result.setField(4, "inLidKwsIdentify")
                        result.setField(5, Either.Left.of<Row, InLidKwsVoiceRule>(calculateRow))
                        result.setField(6,newRecall)
                        result.setField(7, true)
                        result.setField(8, 1)
                        result.setField(9,inLidKwsVoiceRule)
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
                                        it.functor == "inLidKwsIdentify"
                                    }?.apply {
                                        val engine = (this.properties["engine"] as String?) ?: defaultEngine
                                        val engineUrl = engineUrlM[engine] ?: defaultEngineUrl
                                        val engineVoiceUrl = voiceUrlM[engine] ?: defaultVoiceUrl
                                        val engineModelUrl = modelUrlM[engine] ?: defaultModelUrl
                                        val sourceId = (this.properties["sourceId"] as String)
                                        val inLidKws = objectMapper.convertValue<List<InLidKws>>(this.properties["inLidKws"], object : TypeReference<List<InLidKws>>() {})
                                        inLidKws.forEach {
                                            if (it.threshold == null) {
                                                it.threshold = defaultScore
                                            }
                                        }
                                        val inLidKwsVoiceRule = InLidKwsVoiceRule(modelMission.id, defaultIndex, engine, engineUrl, engineVoiceUrl, engineModelUrl, sourceId, inLidKws)
                                        addInLidKwsVoiceRule(modelMission.id,inLidKwsVoiceRule,ctx)
                                    }
                                }
                            }
                            "delete" -> {
                                deleteInLidKwsVoiceRule(modelMission.id,ctx)
                            }
                        }

                    } catch (e: Exception) {
                        logger.error(ExceptionUtils.getStackTrace(e))
                    }
                }

                private fun deleteInLidKwsVoiceRule(missionID: String, ctx: Context) {
                    val broadcastState = ctx.getBroadcastState(ruleDescriptor)
                    broadcastState.remove(missionID)
                }

                private fun addInLidKwsVoiceRule(missionID: String, inLidKwsVoiceRule: InLidKwsVoiceRule, ctx: Context) {
                    val addBroadcastState = ctx.getBroadcastState(ruleDescriptor)
                    addBroadcastState.put(missionID,inLidKwsVoiceRule)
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
            ).forward()

        val columnNames = (columns + listOf("opid", "engine", "version", "sourceId", "taskId", "inLidKws", "inLidKwsIdentify")).toTypedArray()
        val types2 = arrayOfNulls<TypeInformation<String>>(columnNames.size)
        Arrays.fill(types2, Types.STRING)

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
                        RowTypeInfo(
                            types2,
                            columnNames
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
        return mapOf(getOutStreamName() to FlinkStream(inFlinkStream.metadata, outDataStream))
    }
}
