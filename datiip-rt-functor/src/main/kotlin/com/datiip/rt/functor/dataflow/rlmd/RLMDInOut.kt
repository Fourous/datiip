package com.datiip.rt.functor.dataflow.rlmd

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.functor.dataflow.DataflowFunctor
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
import java.util.concurrent.ConcurrentHashMap
import java.util.stream.Collectors


/**
 * created by ZhiHui Liu on 2020/8/11
 */
class RLMDInOut(val modelID: String, private val runlet: Runlet) : DataflowFunctor {
    companion object {

        val rlmdRulesM = MapStateDescriptor<String, RLMDCondition>("rlmdRules",
            BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(RLMDCondition::class.java))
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
        val outputDS = inputDS.connect(missionStream.broadcast(rlmdRulesM))
            .process(object : BroadcastProcessFunction<Row, ObjectNode, RLMDCollectorVo>() {

                private val logger = LoggerFactory.getLogger(RLMDInOut::class.java)

                override fun processElement(value: Row, ctx: ReadOnlyContext, out: Collector<RLMDCollectorVo>) {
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
                        val rlmdRules = ctx.getBroadcastState(rlmdRulesM)
                        val missionIDList = missionIDs.split(",")
                        for (missionID in missionIDList) {
                            val condition: RLMDCondition = rlmdRules.get(missionID) ?: return
                            val resultSet = mutableSetOf<RLMDCollectorVo>()
                            val fieldValueMap = mutableMapOf<String, String>()
                            for (i in columnList.indices) {
                                fieldValueMap[columnList[i]] = tableData.getField(i) as String
                            }
                            val cgi = LocationUtils.getCgiFromTuple(fieldValueMap)
                            logger.info("data cgi: $cgi")
                            val coord = LocationUtils.getCoordFromTuple(tableName, fieldValueMap)
                            logger.info("data coord: $coord")
                            handleTaskMembers(tableName, missionID, rowModelID, tableData, fieldValueMap, cgi, coord, condition, resultSet)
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
                    cgi: Cgi,
                    coord: Coord,
                    condition: RLMDCondition,
                    resultSet: MutableSet<RLMDCollectorVo>
                ) {
                    val geoHash: String = fieldValueMap["geohash"].toString()
                    val accumulator = RLMDAggregateAccumulator()
                    val areaManager = AreaManager()
                    val areaMap: Map<String, RLMDArea> = ConcurrentHashMap()
                    val currentCgiAreaIds: Set<String>? = getAreasByCgi(areaManager, cgi.toString())
                    var currentCgiSubAreas: Set<RLMDSubArea> = HashSet()
                    if (currentCgiAreaIds != null) {
                        currentCgiSubAreas = currentCgiAreaIds.stream()
                            .map { id: String? -> RLMDSubArea(id, cgi.toString()) }.collect(Collectors.toSet())
                    }
                    val currentGeoHashAreaIds: Set<String>? = getAreaByGeoHash(areaManager, areaMap, coord)
                    var currentGeoHashSubAreas: Set<RLMDSubArea> = HashSet()
                    val coordSubAreaId: String = (coord.latitude * 10000).toString() + "_" + coord.longitude * 10000
                    if (currentGeoHashAreaIds != null) {
                        currentGeoHashSubAreas = currentGeoHashAreaIds.stream()
                            .map { id: String? -> RLMDSubArea(id, coordSubAreaId) }.collect(Collectors.toSet())
                    }
                    resultSet.add(RLMDCollectorVo(
                        tableName,
                        modelID,
                        missionID,
                        tableData,
                        "",
                        condition,
                        "",
                        0,
                        0,
                        0,
                        accumulator,
                        System.currentTimeMillis(),
                        currentCgiSubAreas,
                        currentGeoHashSubAreas,
                        cgi,
                        coord
                    ))

                }

                private fun getAreasByCgi(areaManager: AreaManager, cgi: String): Set<String>? {
                    return areaManager.getAreasByCgi(cgi)
                }

                private fun getAreaByGeoHash(areaManager: AreaManager, areaMap: Map<String, RLMDArea>, coord: Coord): Set<String>? {
                    val areaIds: Set<String> = areaManager.getAreaByCoord(coord) ?: return null
                    return areaIds.stream().filter { areaId: String? -> areaMap[areaId]?.isInArea(coord)!! }.collect(Collectors.toSet())
                }

                private fun collect(resultSet: MutableSet<RLMDCollectorVo>, out: Collector<RLMDCollectorVo>) {
                    resultSet.forEach { out.collect(it) }
                }

                private fun addInOutAreaRule(missionID: String, rlmdCondition: RLMDCondition, ctx: Context) {
                    val rlmdRules = ctx.getBroadcastState(rlmdRulesM)
                    rlmdRules.put(missionID, rlmdCondition)
                }

                private fun deleteInOutAreaRule(missionID: String, ctx: Context) {
                    val rlmdRules = ctx.getBroadcastState(rlmdRulesM)
                    rlmdRules.remove(missionID)
                }

                override fun processBroadcastElement(value: ObjectNode, ctx: Context, out: Collector<RLMDCollectorVo>) {
                    try {
                        val objectMapper = ObjectMapper().registerKotlinModule()
                            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                        val modelMission = objectMapper.convertValue(value, ModelMessageOfMission::class.java)
                        when (modelMission.option) {
                            "add" -> {
                                modelMission.runlets.find { it.name == runletName }?.apply {
                                    val functor = this.functors[0]
                                    if (functor.functor == "RLMDInOut") {
                                        val properties = objectMapper.convertValue(functor.properties, ObjectNode::class.java)
                                        val condition = properties["condition"] as ObjectNode
                                        val areaList = condition["areaList"] as ArrayNode
                                        val rlmdCondition = RLMDCondition(areaList)
                                        addInOutAreaRule(modelMission.id, rlmdCondition, ctx)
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
            .keyBy("missionID", "areaId")
            .process(RLMDAggregateFunction())
            .returns(
                RowTypeInfo(
                    arrayOf(
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        RowTypeInfo(
                            arrayOf(Types.INT, Types.LONG, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.INT, Types.INT),
                            arrayOf("inOutType", "captureTime", "areaID", "cgi", "coord", "subAreaId", "subAreaType", "inOut")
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

        return mapOf("RLMDInOut" to FlinkStream(inputMetadata, outputDS))
    }
}
