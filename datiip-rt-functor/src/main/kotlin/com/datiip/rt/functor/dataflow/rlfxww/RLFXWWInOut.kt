package com.datiip.rt.functor.dataflow.rlfxww

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.dataflow.inout.Cgi
import com.datiip.rt.functor.dataflow.inout.Coord
import com.datiip.rt.functor.dataflow.inout.LocationUtils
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
 * created by YuKang Hu on 2020/7/30
 */
class RLFXWWInOut(val modelID: String, private val runlet: Runlet) : DataflowFunctor {

    companion object {

        val rlfxwwRulesM = MapStateDescriptor<String, RLFXWWCondition>("rlfxwwRules",
            BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(RLFXWWCondition::class.java))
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
        val outputDS = inputDS.connect(missionStream.broadcast(rlfxwwRulesM))
            .process(object : BroadcastProcessFunction<Row, ObjectNode, RLFXWWCollectorVo>() {

                private val logger = LoggerFactory.getLogger(RLFXWWInOut::class.java)

                override fun processElement(value: Row, ctx: ReadOnlyContext, out: Collector<RLFXWWCollectorVo>) {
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
                        //val taskMembers = ctx.getBroadcastState(taskMembersM)
                        //val homeAreas = ctx.getBroadcastState(homeAreasM)
                        val rlfxwwRules = ctx.getBroadcastState(rlfxwwRulesM)
                        val missionIDList = missionIDs.split(",")
                        for (missionID in missionIDList) {
                            val condition: RLFXWWCondition = rlfxwwRules.get(missionID) ?: return
                            val resultSet = mutableSetOf<RLFXWWCollectorVo>()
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
                    condition: RLFXWWCondition,
                    resultSet: MutableSet<RLFXWWCollectorVo>
                ) {
                    val captureTime: Long = fieldValueMap["capturetime"]?.toLong()!!
                    val directionFlowMap: RLFXWWAggregateResult? = RLFXWWAggregateResult()
                    val currentCoreAreaIds: MutableSet<String> = HashSet()
                    val geoHash: String = fieldValueMap["geohash"].toString()
                    val cgiStr: String = cgi.toString()
                    val coreAreaManager = AreaManager()
                    val extendedAreaManager = AreaManager()
                    val areaMap: Map<String, RLFXWWArea> = ConcurrentHashMap()
                    val currentCoreGeoHashAreaIds: Set<String> = getCoreAreaByGeoHash(geoHash, coord, coreAreaManager, areaMap)
                    val currentCoreCgiAreaIds: Set<String> = getCoreAreaByCgi(coreAreaManager, cgiStr)
                    currentCoreAreaIds.addAll(currentCoreCgiAreaIds)
                    currentCoreAreaIds.addAll(currentCoreGeoHashAreaIds)
                    val currentExtendedAreaIds: Set<String> = getExtendedAreaByGeoHash(geoHash, coord, extendedAreaManager, areaMap)
                    resultSet.add(RLFXWWCollectorVo(
                        tableName,
                        modelID,
                        missionID,
                        tableData,
                        0,
                        0,
                        0,
                        (captureTime + 999) / 60000 * 60,
                        currentCoreAreaIds,
                        currentExtendedAreaIds,
                        directionFlowMap,
                        areaMap,
                        coord,
                        condition
                    ))
                }

                private fun getCoreAreaByGeoHash(geoHash: String, coord: Coord, coreAreaManager: AreaManager, areaMap: Map<String, RLFXWWArea>): Set<String> {
                    val areaIds: Set<String> = coreAreaManager.getAreaByCoord(coord) ?: return emptySet()
                    return areaIds.stream().filter { areaId: String? -> areaMap[areaId]?.isInCoreArea(coord)!! }.collect(Collectors.toSet())
                }

                private fun getCoreAreaByCgi(coreAreaManager: AreaManager, cgi: String): Set<String> {
                    return coreAreaManager.getAreasByCgi(cgi)!!
                }

                private fun getExtendedAreaByGeoHash(geoHash: String, coord: Coord, extendedAreaManager: AreaManager, areaMap: Map<String, RLFXWWArea>): Set<String> {
                    val areaIds: Set<String> = extendedAreaManager.getAreaByCoord(coord) ?: return emptySet()
                    return areaIds.stream().filter { areaId: String? -> areaMap[areaId]?.isInExtendedArea(coord)!! }.collect(Collectors.toSet())
                }

                private fun collect(resultSet: MutableSet<RLFXWWCollectorVo>, out: Collector<RLFXWWCollectorVo>) {
                    resultSet.forEach { out.collect(it) }
                }

                private fun addInOutAreaRule(missionID: String, rlfxwwCondition: RLFXWWCondition, ctx: Context) {
                    val rlfxwwRulesM = ctx.getBroadcastState(rlfxwwRulesM)
                    rlfxwwRulesM.put(missionID, rlfxwwCondition)
                }

                private fun deleteInOutAreaRule(missionID: String, ctx: Context) {
                    val rlfxwwRulesM = ctx.getBroadcastState(rlfxwwRulesM)
                    rlfxwwRulesM.remove(missionID)
                }

                override fun processBroadcastElement(value: ObjectNode, ctx: Context, out: Collector<RLFXWWCollectorVo>) {
                    try {
                        val objectMapper = ObjectMapper().registerKotlinModule()
                            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                        val modelMission = objectMapper.convertValue(value, ModelMessageOfMission::class.java)
                        when (modelMission.option) {
                            "add" -> {
                                modelMission.runlets.find { it.name == runletName }?.apply {
                                    val functor = this.functors[0]
                                    if (functor.functor == "RLFXWW") {
                                        val properties = objectMapper.convertValue(functor.properties, ObjectNode::class.java)
                                        val condition = properties["condition"] as ObjectNode
                                        val areaList = condition["areaList"] as ArrayNode
                                        val rlfxwwCondition = RLFXWWCondition(areaList)
                                        addInOutAreaRule(modelMission.id, rlfxwwCondition, ctx)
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
            .keyBy("missionID", "flowType", "areaType", "direction")
            .process(RLFXWWAggregateFunction())
            .returns(
                RowTypeInfo(
                    arrayOf(
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        RowTypeInfo(
                            arrayOf(Types.STRING, Types.LONG, Types.INT, Types.INT, Types.INT, Types.STRING, Types.INT, Types.INT, Types.INT, Types.INT, Types.INT, Types.INT, Types.INT, Types.INT, Types.INT),
                            arrayOf("coord", "captureTime", "flowType", "areaType", "direction", "areaID", "north", "northEast", "northWest", "east", "south", "west", "southEast", "southWest", "unknown")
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

        return mapOf("RLFXWW" to FlinkStream(inputMetadata, outputDS))
    }
}



