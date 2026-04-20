package com.datiip.rt.functor.dataflow.ntqy

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.dataflow.ddlk.RTWConstants
import com.datiip.rt.functor.dataflow.inout.Cgi
import com.datiip.rt.functor.dataflow.inout.Coord
import com.datiip.rt.functor.dataflow.inout.LocationUtils
import com.datiip.rt.functor.dataflow.rlfxww.AreaManager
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
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.stream.Collectors
import kotlin.collections.set


/**
 * created by YuKang Hu on 2020/8/7
 */
class NTQYInOut(val modelID: String, private val runlet: Runlet) : DataflowFunctor {

    companion object {

        val inOutRulesM = MapStateDescriptor<String, NTQYCondition>("inOutRules",
            BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(NTQYCondition::class.java))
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

        val outputDS = inputDS.connect(missionStream.broadcast(inOutRulesM))
            .process(object : BroadcastProcessFunction<Row, ObjectNode, NTQYCollectorVo>() {

                private val logger = LoggerFactory.getLogger(NTQYInOut::class.java)

                override fun processElement(value: Row, ctx: ReadOnlyContext, out: Collector<NTQYCollectorVo>) {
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
                        val inOutRules = ctx.getBroadcastState(inOutRulesM)
                        val missionIDList = missionIDs.split(",")
                        for (missionID in missionIDList) {
                            val condition: NTQYCondition = inOutRules.get(missionID) ?: return
                            val resultSet = mutableSetOf<NTQYCollectorVo>()
                            val fieldValueMap = mutableMapOf<String, String>()
                            for (i in columnList.indices) {
                                fieldValueMap[columnList[i]] = tableData.getField(i) as String
                            }

                            handleTaskMembers(tableName, missionID, rowModelID, tableData, fieldValueMap, condition, resultSet)
                            collect(resultSet, out)
                        }
                    } catch (e: Exception) {
                        logger.error(ExceptionUtils.getStackTrace(e))
                    }
                }

                private fun handleTaskMembers(
                    tableName: String,
                    missionID: String,
                    modelID: String,
                    tableData: Row,
                    fieldValueMap: Map<String, String>,
                    condition: NTQYCondition,
                    resultSet: MutableSet<NTQYCollectorVo>
                ) {
                    val cgi = LocationUtils.getCgiFromTuple(fieldValueMap)
                    logger.info("data cgi: $cgi")
                    val coord = LocationUtils.getCoordFromTuple(tableName, fieldValueMap)
                    logger.info("data coord: $coord")
                    val msisdn: String = fieldValueMap["msisdn"].toString()
                    val geohash: String = fieldValueMap["geohash"].toString()
                    val curarea: String = fieldValueMap["curarea"].toString()
                    val homearea: String = fieldValueMap["homearea"].toString()
                    val calltype: String = fieldValueMap["calltype"].toString()
                    val areas: Set<String>
                    val areaManager = AreaManager()
                    val areaMap: ConcurrentHashMap<String, NTQYArea> = ConcurrentHashMap()
                    areas = if ("ps_4g_tb_lbs" == tableName) {
                        getAreaByCoord(geohash, coord, areaManager, areaMap)
                    } else {
                        getAreasByCgi(cgi, areaManager)
                    }
                    val activity: Int = getActivityType(tableName, calltype)

                    resultSet.add(NTQYCollectorVo(
                        tableName,
                        modelID,
                        missionID,
                        tableData,
                        msisdn,
                        curarea,
                        homearea,
                        areas,
                        Instant.now().epochSecond,
                        0,
                        activity,
                        condition
                    ))
                }


                private fun getAreaByCoord(geohash: String, coord: Coord, areaManager: AreaManager, areaMap: Map<String, NTQYArea>): Set<String> {
                    val areaIds: Set<String> = areaManager.getAreaByCoord(coord) ?: return emptySet()
                    return areaIds.stream().filter { areaId: String? -> areaMap[areaId]?.isInArea(coord)!! }.collect(Collectors.toSet())
                }

                private fun getAreasByCgi(cgi: Cgi, areaManager: AreaManager): Set<String> {
                    return areaManager.getAreasByCgi(cgi.toString())!!
                }

                private fun getActivityType(tableName: String, calltype: String): Int {
                    return when (tableName) {
                        "dw_tb_evt", "dw_tb_4g_evt" -> 0
                        "dw_tb_sms", "dw_tb_4g_sms" -> when (calltype) {
                            RTWConstants.CALLTYPE_SEND_SMS -> {
                                3
                            }
                            RTWConstants.CALLTYPE_RECEIVE_SMS -> {
                                4
                            }
                            else -> {
                                0
                            }
                        }
                        "dw_tb_cdr" -> when (calltype) {
                            RTWConstants.CDR_CALLTYPE_CALL -> {
                                1
                            }
                            RTWConstants.CDR_CALLTYPE_BECALL -> {
                                2
                            }
                            else -> {
                                0
                            }
                        }
                        else -> 5
                    }
                }

                private fun collect(resultSet: MutableSet<NTQYCollectorVo>, out: Collector<NTQYCollectorVo>) {
                    resultSet.forEach { out.collect(it) }
                }

                private fun addInOutAreaRule(missionID: String, ntqyCondition: NTQYCondition, ctx: Context) {
                    val inOutRules = ctx.getBroadcastState(inOutRulesM)
                    inOutRules.put(missionID, ntqyCondition)
                }

                private fun deleteInOutAreaRule(missionID: String, ctx: Context) {
                    val inOutRules = ctx.getBroadcastState(inOutRulesM)
                    inOutRules.remove(missionID)
                }

                override fun processBroadcastElement(value: ObjectNode, ctx: Context, out: Collector<NTQYCollectorVo>) {
                    try {
                        val objectMapper = ObjectMapper().registerKotlinModule()
                            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                        val modelMission = objectMapper.convertValue(value, ModelMessageOfMission::class.java)
                        when (modelMission.option) {
                            "add" -> {
                                modelMission.runlets.find { it.name == runletName }?.apply {
                                    val functor = this.functors[0]
                                    if (functor.functor == "NTQYInOut") {
                                        val properties = objectMapper.convertValue(functor.properties, ObjectNode::class.java)
                                        val condition = properties["condition"] as ObjectNode
                                        val areaList = condition["areaList"] as ArrayNode
                                        val ntqyCondition = NTQYCondition(areaList)
                                        addInOutAreaRule(modelMission.id, ntqyCondition, ctx)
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
            .keyBy("missionID", "msisdn")
            .process(NTQYAggregateFunction())
            .returns(
                RowTypeInfo(
                    arrayOf(
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        RowTypeInfo(
                            arrayOf(Types.STRING, Types.LONG, Types.STRING, Types.INT, Types.STRING, Types.STRING, Types.STRING, Types.INT),
                            arrayOf("areas", "captureTime", "msisdn", "status", "areaID", "homeArea", "curArea", "activity")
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

        return mapOf("NTQYInOut" to FlinkStream(inputMetadata, outputDS))
    }


}
