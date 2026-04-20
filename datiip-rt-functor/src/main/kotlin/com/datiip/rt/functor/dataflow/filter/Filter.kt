/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.filter

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.diversion.Criteria
import com.datiip.rt.functor.dataflow.diversion.CriteriaType
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.ObjectNode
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
import java.util.*

/**
 * Created by YouWei Zhang on 2020/4/5.
 */

class Filter(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    companion object {
        val filterRuleM = MapStateDescriptor<String, FilterCondition>("filterRules",
            BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(FilterCondition::class.java))
    }

    override fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>> {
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

        val modelIDIndex = inputTypeInfo.getFieldIndex("modelID")
        val missionIDIndex = inputTypeInfo.getFieldIndex("missionID")

        val outColumns = columns.toTypedArray()
        val types = arrayOfNulls<TypeInformation<String>>(outColumns.size)
        Arrays.fill(types, Types.STRING)
        val dataTypes = RowTypeInfo(
            types,
            outColumns
        )

        val functorConfig = runlet.getDataFlowFunctor()
        val objectMapper1 = ObjectMapper().registerKotlinModule()
             .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)

        val modelRules = functorConfig.properties["rules"]
        val modelRulesStr = objectMapper1.writeValueAsString(modelRules)

        val thisModelID = modelID
        val runletName = runlet.name
        val functorName = functorConfig.functor
        val outDataStream = inFlinkStream.dataStream
            .connect(missionStream.broadcast(filterRuleM))
            .process(object : BroadcastProcessFunction<Row, ObjectNode, Row>() {

                private val logger = LoggerFactory.getLogger(Filter::class.java)

                private lateinit var objectMapper: ObjectMapper

                override fun open(parameters: Configuration) {
                    objectMapper = ObjectMapper().registerKotlinModule().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                }

                override fun processElement(value: Row, ctx: ReadOnlyContext, out: Collector<Row>) {
                    logger.info("filter---------${value}")
                    val streamData = RowTypeInfos.parse(value)
                    val tableName = streamData.tableName
                    val tableDataString = streamData.tableData
                    val tableRow = RowUtil.fromTableData(tableDataString)
                    val rowModelID = if (modelIDIndex != -1) value.getField(modelIDIndex) as String else thisModelID
                    val missionIDs = if (missionIDIndex != -1) value.getField(missionIDIndex) as String else ""
                    val calculateRow = if (resultDataIndex != -1) value.getField(resultDataIndex) as Row else tableRow
                    val recallDescribe = streamData.recallDescribe
                    //如果数据流为空Row，进入下一条流计算
                    if(calculateRow.arity != columns.size){
                        logger.info("row1 length:${calculateRow.arity}")
                        return
                    }

                    val tag = TsData(runletName, functorName, "", "", "")
                    val tagStr = tag.toString()
                    val newRecall = if (recallDescribe.isBlank()) {
                        tagStr
                    } else {
                        "$recallDescribe###$tagStr"
                    }
                    val resultStr = RowUtil.toTableData(calculateRow)
                    val rowValues = resultStr.split("|++|")
                    val rowV = Row(calculateRow.arity)
                    for (i in columns.indices) {
                        rowV.setField(i, rowValues[i].toString())
                    }
                    val missionIDList = missionIDs.split(",")
                    val filterRules = ctx.getBroadcastState(filterRuleM)
                    val missionIdAndRuleM = mutableMapOf<String, ArrayNode>()
                    filterRules.immutableEntries().forEach {
                        val filterRule = it.value
                        missionIdAndRuleM[it.key] = filterRule.rules
                    }
                    val defaultRules = objectMapper.readValue(modelRulesStr, ArrayNode::class.java)

                    for (missionID in missionIDList) {
                        val rules = missionIdAndRuleM[missionID] ?: defaultRules
                        val rowTemp = Row(7)
                        rowTemp.setField(0, tableName)
                        rowTemp.setField(1, rowModelID)
                        rowTemp.setField(2, missionID)
                        rowTemp.setField(3, tableDataString)
                        rowTemp.setField(4, "filter")
                        rowTemp.setField(5, rowV)
                        rowTemp.setField(6, newRecall)

                        val criteria = Criteria.parse(columns, CriteriaType.OR, rules)
                        if (criteria.filter(rowTemp)) {
                            val row = Row(7)
                            row.setField(0, tableName)
                            row.setField(1, rowModelID)
                            row.setField(2, missionID)
                            row.setField(3, tableDataString)
                            row.setField(4, "filter")
                            row.setField(5, rowV)
                            row.setField(6, rowTemp.getField(6) as String)
                            out.collect(row)
                        }
                    }
                }

                private fun addFilterRule(missionID: String, filterCondition: FilterCondition, ctx: Context) {
                    val filterRules = ctx.getBroadcastState(filterRuleM)
                    filterRules.put(missionID, filterCondition)
                }

                private fun deleteFilterRule(missionID: String, ctx: Context) {
                    val filterRules = ctx.getBroadcastState(filterRuleM)
                    filterRules.remove(missionID)
                }

                override fun processBroadcastElement(value: ObjectNode, ctx: Context, out: Collector<Row>) {
                    try {
                        val objectMapper = ObjectMapper().registerKotlinModule()
                            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                        val modelMission = objectMapper.convertValue(value, ModelMessageOfMission::class.java)
                        when (modelMission.option) {
                            "add" -> {
                                modelMission.runlets.find { it.name == runletName }?.apply {
                                    val functor = this.functors[0]
                                    if (functor.functor == "filter") {
                                        val properties = objectMapper.convertValue(functor.properties, ObjectNode::class.java)
                                        val rules = properties["rules"] as ArrayNode
                                        val filterCondition = FilterCondition(rules)
                                        addFilterRule(modelMission.id, filterCondition, ctx)
                                    }
                                }
                            }
                            "delete" -> deleteFilterRule(modelMission.id, ctx)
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

        return mapOf("filter" to FlinkStream(inFlinkStream.metadata, outDataStream))
    }
}
