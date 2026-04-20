package com.datiip.rt.functor.dataflow.inoutljyj

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.DataflowFunctor
import com.datiip.rt.functor.dataflow.inout.AreaConditionParser
import com.datiip.rt.functor.dataflow.inout.InOutArea
import com.datiip.rt.functor.dataflow.inout.InOutAreaCollectorVo
import com.datiip.rt.functor.dataflow.inout.JCZDQYAggregateFunction
import com.datiip.rt.functor.dataflow.inout.JCZDQYCondition
import com.datiip.rt.functor.dataflow.inout.LocationUtils
import com.datiip.rt.metadata.MetaData
import com.datiip.rt.metadata.Table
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
import org.apache.flink.streaming.api.transformations.StreamTransformation
import org.apache.flink.streaming.api.transformations.UnionTransformation
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory

/**
 * created by YuKang Hu on 2020/7/23
 */
class InOutAreaLJYJ(val modelID: String, private val runlet: Runlet) : DataflowFunctor {

    companion object {

        val inOutRulesM = MapStateDescriptor<String, JCZDQYCondition>("inOutRules",
            BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(JCZDQYCondition::class.java))
    }

    override fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>> {

        // 获取输入的datastream和它的metadata
        val tables = mutableListOf<Table>()
        val dataStreams = mutableListOf<DataStream<Row>>()
        val tableColumnsM = mutableMapOf<String, List<String>>()
        runlet.depends.forEach {
            val streamName = it.stream
            val streamList = inputStreams[it.name] ?: throw IllegalArgumentException("runlet not found, ${it.name}")
            val flinkStream = streamList[streamName]
                ?: throw IllegalArgumentException("Input stream not found, $streamName")
            tables.addAll(flinkStream.metadata.tables)
            // 获取前置输入的rowTypeInfo
            val inputTypeInfo = flinkStream.dataStream.type as RowTypeInfo
            // 不包含resultData一定是输入算子，如果是输入算子则使用tableData进行计算，否则使用resultData进行计算
            val resultDataIndex = inputTypeInfo.getFieldIndex("resultData")

            val columns = if (resultDataIndex == -1) {
                // 是输入算子则使用tableData进行计算，输入算子的streamName是resourceID
                flinkStream.metadata.tables.find { table -> table.name == streamName }?.columns?.map { it.name }
                    ?: throw IllegalArgumentException("$streamName does not exists.")
            } else {
                // 使用resultData进行计算
                (inputTypeInfo.getTypeAt<Row>(resultDataIndex) as RowTypeInfo).fieldNames.toList()
            }
            val thisModelID = modelID
            val typeInfo = RowTypeInfo(
                arrayOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, TypeInformation.of(Row::class.java)),
                arrayOf("tableName", "modelID", "missionID", "tableData", "resultTableName", "resultData")
            )
            // 转换成相同的格式类型，用于后续的算子union
            val singleOutputStreamOperator = flinkStream.dataStream.map { value ->
                val streamData = RowTypeInfos.parse(value)
                val tableName = streamData.tableName
                val dataModelID = if (streamData.modelID.isNotEmpty()) streamData.modelID else thisModelID
                val missionID = streamData.missionID
                val tableDataString = streamData.tableData
                val tableData = RowUtil.fromTableData(tableDataString)
                val calculateRow = if (resultDataIndex != -1) streamData.resultData else tableData

                val row = Row(6)
                row.setField(0, tableName)
                row.setField(1, dataModelID)
                row.setField(2, missionID)
                row.setField(3, tableDataString)
                row.setField(4, streamName)
                row.setField(5, calculateRow)
                row
            }.returns(typeInfo)
            dataStreams.add(singleOutputStreamOperator)
            tableColumnsM[streamName] = columns
        }

        val stream = if (dataStreams.size == 1) {
            dataStreams[0]
        } else {
            val iterator = dataStreams.iterator()
            val base = iterator.next()
            iterator.remove()
            val unionedTransforms: MutableList<StreamTransformation<Row>> = ArrayList()
            unionedTransforms.add(base.transformation)
            val var3: Array<DataStream<Row>> = dataStreams.toTypedArray()
            val var4: Int = dataStreams.size

            for (var5 in 0 until var4) {
                val newStream: DataStream<Row> = var3[var5]
                require(base.type == newStream.type) { "Cannot union streams of different types: " + base.type + " and " + newStream.type }
                unionedTransforms.add(newStream.transformation)
            }
            DataStream(base.executionEnvironment, UnionTransformation<Row>(unionedTransforms))
        }

        val (inputMetadata, inputDS) = FlinkStream(MetaData(tables), stream)

        val inputTypeInfo = inputDS.type as RowTypeInfo
        val tableNameIndex = inputTypeInfo.getFieldIndex("tableName")
        if (tableNameIndex == -1) {
            throw IllegalArgumentException("No tableName field in dataStream")
        }

        val modelIDIndex = inputTypeInfo.getFieldIndex("modelID")
        if (modelIDIndex == -1) {
            throw IllegalArgumentException("No modelID field in dataStream")
        }

        val runletName = runlet.name
        val outputDS = inputDS.connect(missionStream.broadcast(inOutRulesM))
            .process(object : BroadcastProcessFunction<Row, ObjectNode, InOutAreaCollectorVo>() {

                private val logger = LoggerFactory.getLogger(InOutAreaLJYJ::class.java)

                override fun processElement(value: Row, ctx: ReadOnlyContext, out: Collector<InOutAreaCollectorVo>) {
                    try {
                        val tableName = value.getField(0) as String
                        val rowModelID = value.getField(1) as String
                        val missionIDs = value.getField(2) as String
                        val tableDataString = value.getField(3) as String
                        val tableData = RowUtil.fromTableData(tableDataString)
                        val streamName = value.getField(4) as String
                        val calculateRow = value.getField(5) as Row
                        val columnList = tableColumnsM[streamName] ?: return

                        val inOutRules = ctx.getBroadcastState(InOutArea.inOutRulesM)
                        val missionIDList = missionIDs.split(",")
                        val fieldValueMap = mutableMapOf<String, String>()
                        for (i in columnList.indices) {
                            fieldValueMap[columnList[i]] = calculateRow.getField(i) as String
                        }

                        val captureTime = fieldValueMap["capturetime"]?.toLong() ?: System.currentTimeMillis()
                        val cgi = LocationUtils.getCgiFromTuple(fieldValueMap)
                        logger.info("data cgi: $cgi")
                        val coord = LocationUtils.getCoordFromTuple(tableName, fieldValueMap)
                        logger.info("data coord: $coord")

                        for (missionID in missionIDList) {
                            val condition: JCZDQYCondition = inOutRules.get(missionID) ?: return
                            out.collect(InOutAreaCollectorVo(
                                tableName,
                                rowModelID,
                                missionID,
                                tableData,
                                captureTime,
                                cgi,
                                coord,
                                condition
                            ))
                        }
                    } catch (e: Exception) {
                        logger.error(ExceptionUtils.getStackTrace(e))
                    }
                }

                private fun addInOutAreaRule(missionID: String, jczdqyCondition: JCZDQYCondition, ctx: Context) {
                    val inOutRules = ctx.getBroadcastState(inOutRulesM)
                    inOutRules.put(missionID, jczdqyCondition)
                }

                private fun deleteInOutAreaRule(missionID: String, ctx: Context) {
                    val inOutRules = ctx.getBroadcastState(inOutRulesM)
                    inOutRules.remove(missionID)
                }

                override fun processBroadcastElement(value: ObjectNode, ctx: Context, out: Collector<InOutAreaCollectorVo>) {
                    try {
                        val objectMapper = ObjectMapper().registerKotlinModule()
                            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                        val modelMission = objectMapper.convertValue(value, ModelMessageOfMission::class.java)
                        when (modelMission.option) {
                            "add" -> {
                                modelMission.runlets.find { it.name == runletName }?.apply {
                                    val functor = this.functors[0]
                                    if (functor.functor == "inOutAreaLJYJ") {
                                        val condition = objectMapper.convertValue(functor.properties, ObjectNode::class.java)
                                        val calType = (condition["calType"] as TextNode).textValue()
                                        val inOutType = (condition["inOutType"] as TextNode).textValue()
                                        val beginTime = (condition["beginTime"] as TextNode).textValue()
                                        val endTime = (condition["endTime"] as TextNode).textValue()
                                        val warningSpanTime = (condition["warningSpanTime"] as TextNode).textValue().toLong()
                                        val areaList = condition["areaList"] as ArrayNode
                                        val areaListTransform = AreaConditionParser.arrayNode(areaList)
                                        val leaveTimes = condition["leaveTimes"] as ArrayNode?
                                        val jczdqyCondition = JCZDQYCondition(calType, inOutType, beginTime, endTime, warningSpanTime, areaListTransform, leaveTimes)
                                        addInOutAreaRule(modelMission.id, jczdqyCondition, ctx)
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
            .process(JCZDQYAggregateFunction())
            .returns(
                RowTypeInfo(
                    arrayOf(
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        Types.STRING,
                        RowTypeInfo(
                            arrayOf(Types.STRING, Types.LONG, Types.STRING, Types.STRING, Types.LONG, Types.STRING, Types.DOUBLE, Types.DOUBLE),
                            arrayOf("inOutType", "captureTime", "areaID", "status", "stayTime", "lastCgi", "lastLon", "lastLat")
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

        return mapOf("inOutAreaLJYJ" to FlinkStream(inputMetadata, outputDS))
    }

}
