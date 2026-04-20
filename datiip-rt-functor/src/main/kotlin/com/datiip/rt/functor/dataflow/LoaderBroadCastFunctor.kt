/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.metadata.MetaData
import com.datiip.rt.metadata.Table
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.flink.api.common.state.MapStateDescriptor
import org.apache.flink.api.common.typeinfo.BasicTypeInfo
import org.apache.flink.api.common.typeinfo.TypeHint
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.typeutils.ListTypeInfo
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.apache.flink.util.OutputTag
import org.slf4j.LoggerFactory

/**
 * created by Xiao Zeng on 2020/4/22
 */
class LoaderBroadCastFunctor(val modelID: String, private val runlet: Runlet) : DataflowFunctor {
    companion object {
        val metadataDescriptor = MapStateDescriptor("loaderMetadata",
            BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(MetaData::class.java))
        val notifyDescriptor = MapStateDescriptor("notify",
            BasicTypeInfo.STRING_TYPE_INFO, ListTypeInfo.of(object : TypeHint<MutableMap<String, String>>() {}))
        val sideOutput = OutputTag("notify", RowTypeInfo(
            arrayOf(
                Types.STRING,
                Types.STRING,
                Types.STRING,
                Types.STRING,
                Types.STRING,
                Types.STRING,
                Types.STRING,
                TypeInformation.of(Table::class.java),
                Types.STRING
            ),
            arrayOf(
                "tableName",
                "modelID",
                "missionID",
                "tableData",
                "resultTableName",
                "resultData",
                "recallDescribe",
                "table",
                "notify"
            )
        ))
    }

    override fun invoke(inputStreams: Map<String, Map<String, FlinkStream<Row>>>, missionStream: DataStream<ObjectNode>): Map<String, FlinkStream<Row>> {
        val (dataflowName, streamName) = runlet.depends[0]
        val inFlinkStream = inputStreams[dataflowName]?.get(streamName)
            ?: throw IllegalArgumentException("Input stream not found")

        val inputTypeInfo = inFlinkStream.dataStream.type as RowTypeInfo
        val tableNameIndex = inputTypeInfo.getFieldIndex("tableName")
        if (tableNameIndex == -1) {
            throw IllegalArgumentException("No tableName field in dataStream")
        }

        val modelIDIndex = inputTypeInfo.getFieldIndex("modelID")
        if (modelIDIndex == -1) {
            throw IllegalArgumentException("No modelID field in dataStream")
        }
        val missionIDIndex = inputTypeInfo.getFieldIndex("missionID")
        if (missionIDIndex == -1) {
            throw IllegalArgumentException("No missionID field in dataStream")
        }
        val tableDataIndex = inputTypeInfo.getFieldIndex("tableData")
        if (tableDataIndex == -1) {
            throw IllegalArgumentException("No tableData field in dataStream")
        }
        val resultDataIndex = inputTypeInfo.getFieldIndex("resultData")
        if (resultDataIndex == -1) {
            throw IllegalArgumentException("No resultData field in dataStream")
        }
        val resultTableNameIndex = inputTypeInfo.getFieldIndex("resultTableName")
        if (resultTableNameIndex == -1) {
            throw IllegalArgumentException("No resultTableName field in dataStream")
        }

        val recallDescribeIndex = inputTypeInfo.getFieldIndex("recallDescribe")
        if (recallDescribeIndex == -1) {
            throw IllegalArgumentException("No recallDescribe field in dataStream")
        }

        val outputStream = inFlinkStream.dataStream
            .connect(missionStream.broadcast(metadataDescriptor, notifyDescriptor))
            .process(object : BroadcastProcessFunction<Row, ObjectNode, Row>() {

                override fun processElement(value: Row, ctx: ReadOnlyContext, out: Collector<Row>) {
                    try {
                        val metadataMap = ctx.getBroadcastState(metadataDescriptor)
                        val notifyMap = ctx.getBroadcastState(notifyDescriptor)
                        val resultTableName = value.getField(resultTableNameIndex) as String
                        val modelID = value.getField(modelIDIndex) as String
                        val missionIDs = value.getField(missionIDIndex) as String
                        logger.info("find result table columns.")
                        val table = metadataMap[modelID].tables.find {
                            resultTableName == it.name
                        } ?: return
                        val data = Row(value.arity + 1)
                        val missionIDList = missionIDs.split(",")
                        for (missionID in missionIDList) {
                            // jdbc数据入库
                            for (i in 0 until value.arity) {
                                data.setField(i, value.getField(i))
                            }
                            data.setField(missionIDIndex, missionID)
                            data.setField(value.arity, table)
                            out.collect(data)
                            // ice消息通知
                            val notify = notifyMap[modelID]?.get(missionID)
                            if (notify.isNullOrEmpty()) continue
                            val sideOut = Row(data.arity + 1)
                            for (i in 0 until data.arity) {
                                sideOut.setField(i, data.getField(i))
                            }
                            data.setField(missionIDIndex, missionID)
                            sideOut.setField(data.arity, notify)
                            ctx.output(sideOutput, sideOut)
                        }
                    } catch (e: Exception) {
                        logger.error(ExceptionUtils.getStackTrace(e))
                    }
                }

                private fun removeMission(missionID: String, modelID: String, ctx: Context) {
                    val notifyBroadcast = ctx.getBroadcastState(notifyDescriptor)
                    notifyBroadcast[modelID]?.remove(missionID)
                }

                private fun addMission(missionID: String, modelID: String, address: String, ctx: Context) {
                    removeMission(modelID, missionID, ctx)
                    val notifyBroadcast = ctx.getBroadcastState(notifyDescriptor)
                    val missionToNotify = notifyBroadcast[modelID] ?: mutableMapOf()
                    missionToNotify[missionID] = address
                    notifyBroadcast.put(modelID, missionToNotify)
                }

                private fun removeMetadata(modelID: String, ctx: Context) {
                    val metadataBroadcast = ctx.getBroadcastState(metadataDescriptor)
                    metadataBroadcast.remove(modelID)
                }

                private fun addMetadata(modelID: String, metaDataJson: ObjectNode, ctx: Context) {
                    removeMetadata(modelID, ctx)
                    val metadataBroadcast = ctx.getBroadcastState(metadataDescriptor)
                    val objectMapper = ObjectMapper().registerKotlinModule()
                        .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    val metaData = objectMapper.convertValue(metaDataJson, MetaData::class.java)
                    metadataBroadcast.put(modelID, metaData)
                }

                private val logger = LoggerFactory.getLogger(LoaderBroadCastFunctor::class.java)

                override fun processBroadcastElement(value: ObjectNode, ctx: Context, out: Collector<Row>) {
                    try {
                        val option = (value["option"] as TextNode).textValue()
                        val modelID = (value["modelID"] as TextNode).textValue()
                        when (option) {
                            "add" -> {
                                val missionID = (value["id"] as TextNode).textValue()
                                addMission(missionID, modelID, (value["notify"] as TextNode).textValue(), ctx)
                            }
                            "delete" -> {
                                val missionID = (value["id"] as TextNode).textValue()
                                removeMission(missionID, modelID, ctx)
                            }
                            "register" -> {
                                val metadata = value["metadata"] as ObjectNode
                                addMetadata(modelID, metadata, ctx)
                            }
                            "unRegister" -> {
                                removeMetadata(modelID, ctx)
                            }
                            else -> return
                        }
                    } catch (e: Exception) {
                        logger.error(ExceptionUtils.getStackTrace(e))
                    }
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
                        Types.STRING,
                        Types.STRING,
                        TypeInformation.of(Table::class.java)
                    ),
                    arrayOf(
                        "tableName",
                        "modelID",
                        "missionID",
                        "tableData",
                        "resultTableName",
                        "resultData",
                        "recallDescribe",
                        "table"
                    )
                ))
        outputStream.transformation.name = runlet.name
        outputStream.parallelism = runlet.parallelism

        return mapOf("loader" to FlinkStream(inFlinkStream.metadata, outputStream))
    }
}
