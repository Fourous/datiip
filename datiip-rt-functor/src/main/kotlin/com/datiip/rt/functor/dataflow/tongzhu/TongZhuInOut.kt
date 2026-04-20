package com.datiip.rt.functor.dataflow.tongzhu

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.functor.dataflow.DataflowFunctor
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
import org.apache.flink.api.java.typeutils.ListTypeInfo
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory

/**
 * created by YuKang Hu on 2020/8/13
 */
class TongZhuInOut(val modelID: String, private val runlet: Runlet) : DataflowFunctor {

    companion object {

        val tongZhuMembersM = MapStateDescriptor<String, List<TongZhuMember>>("tongZhuMembers",
            BasicTypeInfo.STRING_TYPE_INFO, ListTypeInfo(TongZhuMember::class.java))

        val inOutRulesM = MapStateDescriptor<String, TongZhuCondition>("inOutRules",
            BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(TongZhuCondition::class.java))
    }

    override fun invoke(inputStreams: Map<String, Map<String, FlinkStream<Row>>>, missionStream: DataStream<ObjectNode>): Map<String, FlinkStream<Row>> {
        val (inRunletName, inStreamName) = runlet.depends[0]
        val inFlinkStream = inputStreams[inRunletName]?.get(inStreamName)
            ?: throw IllegalArgumentException("Input stream not found")
        val (inputMetadata, inputDS) = inFlinkStream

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

        val runletName = runlet.name

        val outputDS = inputDS.connect(missionStream.broadcast(tongZhuMembersM, inOutRulesM))
            .process(object : BroadcastProcessFunction<Row, ObjectNode, TongZhuCollectorVo>() {

                private val logger = LoggerFactory.getLogger(TongZhuInOut::class.java)

                override fun processElement(value: Row, ctx: ReadOnlyContext, out: Collector<TongZhuCollectorVo>) {
                    try {
                        // 获取到任务规则列表
                        val tableName = value.getField(tableNameIndex) as String
                        val rowModelID = value.getField(modelIDIndex) as String
                        val missionIDs = value.getField(missionIDIndex) as String
                        val tableData = RowUtil.fromTableData(value.getField(tableDataIndex) as String)
                        val table = inputMetadata.tables.find {
                            it.name == tableName
                        } ?: return
                        val columnList = table.columns.map {
                            it.name
                        }
                        val tongZhuMembers = ctx.getBroadcastState(tongZhuMembersM)
                        val inOutRules = ctx.getBroadcastState(inOutRulesM)
                        val missionIDList = missionIDs.split(",")
                        for (missionID in missionIDList) {
                            val condition: TongZhuCondition = inOutRules.get(missionID) ?: return
                            val resultSet = mutableSetOf<TongZhuCollectorVo>()
                            val fieldValueMap = mutableMapOf<String, String>()
                            for (i in columnList.indices) {
                                fieldValueMap[columnList[i]] = tableData.getField(i) as String
                            }
                            val tongZhuMemberList = tongZhuMembers.get(missionID) ?: emptyList()
                            handleTongZhuMembers(tableName, missionID, rowModelID, tableData, tongZhuMemberList, fieldValueMap, condition, resultSet)
                            collect(resultSet, out)
                        }
                    } catch (e: Exception) {
                        logger.error(ExceptionUtils.getStackTrace(e))
                    }
                }

                private fun handleTongZhuMembers(
                    tableName: String,
                    missionID: String,
                    modelID: String,
                    tableData: Row,
                    tongZhuMemberList: List<TongZhuMember>,
                    fieldValueMap: Map<String, String>,
                    condition: TongZhuCondition,
                    resultSet: MutableSet<TongZhuCollectorVo>
                ) {
                    val lgbm = fieldValueMap["lgbm"]
                    val relate_lgbm = fieldValueMap["relate_lgbm"]
                    val rzfh = fieldValueMap["rzfh"]
                    val relate_rzfh = fieldValueMap["relate_rzfh"]
                    for (tongZhuMember in tongZhuMemberList) {
                        val zjhm = tongZhuMember.zjhm
                        val relate_zjhm = tongZhuMember.relate_zjhm
                        if (zjhm.isNotEmpty() && relate_zjhm.isNotEmpty() && zjhm != relate_zjhm && tongZhuMemberList.size > condition.threashold) {
                            resultSet.add(TongZhuCollectorVo(
                                tableName,
                                modelID,
                                missionID,
                                tableData,
                                lgbm!!,
                                relate_lgbm!!,
                                zjhm,
                                relate_zjhm,
                                System.currentTimeMillis(),
                                System.currentTimeMillis(),
                                rzfh!!,
                                relate_rzfh!!,
                                condition
                            ))
                        }
                    }
                }


                private fun collect(resultSet: MutableSet<TongZhuCollectorVo>, out: Collector<TongZhuCollectorVo>) {
                    resultSet.forEach { out.collect(it) }
                }

                private fun addInOutAreaRule(missionID: String, tongZhuMemberList: List<TongZhuMember>, tongZhuCondition: TongZhuCondition, ctx: Context) {
                    val tongZhuMembers = ctx.getBroadcastState(tongZhuMembersM)
                    val inOutRules = ctx.getBroadcastState(inOutRulesM)
                    tongZhuMembers.put(missionID, tongZhuMemberList)
                    inOutRules.put(missionID, tongZhuCondition)
                }

                private fun deleteInOutAreaRule(missionID: String, ctx: Context) {
                    val tongZhuMembers = ctx.getBroadcastState(tongZhuMembersM)
                    val inOutRules = ctx.getBroadcastState(inOutRulesM)
                    tongZhuMembers.remove(missionID)
                    inOutRules.remove(missionID)
                }

                override fun processBroadcastElement(value: ObjectNode, ctx: Context, out: Collector<TongZhuCollectorVo>) {
                    try {
                        val objectMapper = ObjectMapper().registerKotlinModule()
                            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                        val modelMission = objectMapper.convertValue(value, ModelMessageOfMission::class.java)
                        when (modelMission.option) {
                            "add" -> {
                                modelMission.runlets.find { it.name == runletName }?.apply {
                                    val functor = this.functors[0]
                                    if (functor.functor == "tongZhu") {
                                        val properties = objectMapper.convertValue(functor.properties, ObjectNode::class.java)
                                        val tongZhuMemberList = properties["tongZhuMember"] as ArrayNode
                                        val tongZhuMembers: List<TongZhuMember> = objectMapper.convertValue(tongZhuMemberList, object : TypeReference<List<TongZhuMember>>() {})
                                        val condition = properties["condition"] as ObjectNode
                                        val tongzhu = (condition["tongzhu"] as TextNode).textValue()
                                        val tongZhuCondition = TongZhuCondition(tongzhu)
                                        addInOutAreaRule(modelMission.id, tongZhuMembers, tongZhuCondition, ctx)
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
            .keyBy("missionID", "zjhm", "relate_zjhm", "condition")
            .process(TongZhuAggregateFunction())
            .returns(
                RowTypeInfo(
                    arrayOf(
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        RowTypeInfo(
                            arrayOf(Types.STRING, Types.LONG, Types.STRING, Types.STRING, Types.STRING, Types.LONG, Types.STRING, Types.STRING),
                            arrayOf("lgbm", "rzsj", "zjhm", "rzfh", "relate_lgbm", "relate_rzsj", "relate_zjhm", "relate_rzfh")
                        )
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

        return mapOf("tongZhu" to FlinkStream(inputMetadata, outputDS))
    }
}
