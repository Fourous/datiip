package com.datiip.rt.functor.dataflow.inoutMBQY

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.dataflow.inout.LocationUtils
import com.datiip.rt.metadata.model.Runlet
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
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory

/**
 * created by YuKang Hu on 2020/7/24
 */
class MBQYInOut(val modelID: String, private val runlet: Runlet) : DataflowFunctor {

    companion object {

        val inOutRulesM = MapStateDescriptor<String, MBQYCondition>("inOutRules",
            BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(MBQYCondition::class.java))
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
            .process(object : BroadcastProcessFunction<Row, ObjectNode, MBQYInOutAreaCollectorVo>() {

                private val logger = LoggerFactory.getLogger(MBQYInOut::class.java)

                override fun processElement(value: Row, ctx: ReadOnlyContext, out: Collector<MBQYInOutAreaCollectorVo>) {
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
                            val condition: MBQYCondition = inOutRules.get(missionID) ?: return
                            val fieldValueMap = mutableMapOf<String, String>()
                            for (i in columnList.indices) {
                                fieldValueMap[columnList[i]] = tableData.getField(i) as String
                            }
                            val cgi = LocationUtils.getCgiFromTuple(fieldValueMap)
                            logger.info("data cgi: $cgi")
                            val coord = LocationUtils.getCoordFromTuple(tableName, fieldValueMap)
                            logger.info("data coord: $coord")
                            val currentAreaStatus = AreaStatusUtil.getAreaStatus(condition, cgi, coord)
                            val curArea = fieldValueMap["curArea"]
                            val hasBeenInArea = LocationUtils.isEmptyCoord(coord)
                            out.collect(MBQYInOutAreaCollectorVo(
                                tableName,
                                rowModelID,
                                missionID,
                                tableData,
                                System.currentTimeMillis(),
                                curArea ?: return,
                                currentAreaStatus.statusType,
                                currentAreaStatus,
                                coord,
                                fieldValueMap,
                                hasBeenInArea,
                                condition
                            ))
                        }
                    } catch (e: Exception) {
                        logger.error(ExceptionUtils.getStackTrace(e))
                    }
                }

                private fun addInOutAreaRule(missionID: String, mbqyCondition: MBQYCondition, ctx: Context) {
                    val inOutRules = ctx.getBroadcastState(inOutRulesM)
                    inOutRules.put(missionID, mbqyCondition)
                }

                private fun deleteInOutAreaRule(missionID: String, ctx: Context) {
                    val inOutRules = ctx.getBroadcastState(inOutRulesM)
                    inOutRules.remove(missionID)
                }

                override fun processBroadcastElement(value: ObjectNode, ctx: Context, out: Collector<MBQYInOutAreaCollectorVo>) {
                    try {
                        val objectMapper = ObjectMapper().registerKotlinModule()
                            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                        val modelMission = objectMapper.convertValue(value, ModelMessageOfMission::class.java)
                        when (modelMission.option) {
                            "add" -> {
                                modelMission.runlets.find { it.name == runletName }?.apply {
                                    val functor = this.functors[0]
                                    if (functor.functor == "MBQYInOut") {
                                        val condition = objectMapper.convertValue(functor.properties, ObjectNode::class.java)
                                        val calType = (condition["calType"] as TextNode).textValue()
                                        val inOutType = (condition["inOutType"] as TextNode).textValue()
                                        val appearcity = (condition["appearcity"] as TextNode).textValue()
                                        val areaList = condition["areaList"] as ArrayNode
                                        val mbqyCondition = MBQYCondition(calType, inOutType, areaList, appearcity)
                                        addInOutAreaRule(modelMission.id, mbqyCondition, ctx)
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
            .keyBy("missionID")
            .process(MBQYAggregateFunction())
            .returns(
                RowTypeInfo(
                    arrayOf(
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        RowTypeInfo(
                            arrayOf(Types.STRING, Types.LONG, Types.INT, Types.LONG, Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING),
                            arrayOf("inOutType", "captureTime", "isLast", "stay", "districtId", "des", "groupID", "net", "province")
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

        return mapOf("MBQYInOut" to FlinkStream(inputMetadata, outputDS))
    }
}
