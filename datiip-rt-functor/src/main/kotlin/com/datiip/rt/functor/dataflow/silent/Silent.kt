/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.silent

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.netty.protocol.ModelMessageOfMission
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.common.row.TsData
import com.datiip.rt.common.rowtypeinfo.RowTypeInfos
import com.datiip.rt.functor.dataflow.DataflowFunctor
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
import org.apache.flink.api.common.state.ValueState
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.api.common.typeinfo.BasicTypeInfo
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.api.common.typeinfo.Types
import org.apache.flink.api.java.tuple.Tuple
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction
import org.apache.flink.streaming.api.transformations.StreamTransformation
import org.apache.flink.streaming.api.transformations.UnionTransformation
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.slf4j.LoggerFactory
import java.util.ArrayList
import java.util.concurrent.TimeUnit

/**
 * Created by YouWei Zhang on 2020/4/10.
 */
class Silent(val modelID: String, private val runlet: Runlet) : DataflowFunctor {

    companion object {

        // 定义了静默的任务规则的状态描述，如果算子没有任务规则，则不需要定义。
        val silentRuleDescriptor = MapStateDescriptor<String, SilentRule>("silentRules",
            BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(SilentRule::class.java))
    }

    @Suppress("UNCHECKED_CAST")
    override fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>> {

        // 获取输入的datastream和它的metadata
        val tables = mutableListOf<Table>()
        val dataStreams = mutableListOf<DataStream<Row>>()
        val tableColumnsM = mutableMapOf<String, List<String>>()
        runlet.depends.forEach {
            val thisModelID = modelID
            val runletName = runlet.name
            val functor = runlet.functors[0]
            val functorName = (functor["functor"] as TextNode).textValue()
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
                flinkStream.metadata.tables.find { table -> table.name == streamName }?.columns?.map { column -> column.name }
                    ?: throw IllegalArgumentException("$streamName does not exists.")
            } else {
                // 使用resultData进行计算
                (inputTypeInfo.getTypeAt<Row>(resultDataIndex) as RowTypeInfo).fieldNames.toList()
            }
            val typeInfo = RowTypeInfo(
                arrayOf(Types.STRING, Types.STRING, Types.STRING, Types.STRING, Types.STRING, TypeInformation.of(Row::class.java), Types.STRING),
                arrayOf("tableName", "modelID", "missionID", "tableData", "resultTableName", "resultData","recallDescribe")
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

                val recallDescribe = streamData.recallDescribe
                val tag = TsData(runletName, functorName, "silent", "", "")
                val tagStr = tag.toString()
                val newRecall = if (recallDescribe.isBlank()) {
                    tagStr
                } else {
                    "$recallDescribe###$tagStr"
                }

                val row = Row(7)
                row.setField(0, tableName)
                row.setField(1, dataModelID)
                row.setField(2, missionID)
                row.setField(3, tableDataString)
                row.setField(4, streamName)
                row.setField(5, calculateRow)
                row.setField(6, newRecall)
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

        // 获取functor的配置，dataflow的runlet只有一个dataflow的算子，所以直接取第一个functor的配置即可。
        val functorConfig = runlet.getDataFlowFunctor()

        val defaultTimeUnit = TimeUnit.valueOf((functorConfig.properties["timeUnit"] as String))
        // 获取构建模型时的默认静默时间间隔
        val defaultSilentInterval = (functorConfig.properties["silent-interval"] as Int?)?.toLong() ?: -1
        if (defaultSilentInterval == -1L) {
            throw IllegalArgumentException("silent-interval should be neither null nor negative.")
        }
        val defaultSilentMills = defaultTimeUnit.toMillis(defaultSilentInterval)

        val resourcesConf = functorConfig.properties["resources"] as List<Map<String, Any>>? ?: listOf()
        val defaultResourceColumnM = resourcesConf.map {
            val resourceID = it["resourceID"] as String
            val column = it["column"] as String
            resourceID to column
        }.toMap()

        val runletName = runlet.name
        // 实现算子的业务计算，得到输出的dataStream
        val outputDS = inputDS.connect(missionStream.broadcast(silentRuleDescriptor)) // 连接任务流，如果算子没有任务规则，则不需要连接任务流。
            .process(object : BroadcastProcessFunction<Row, ObjectNode, Row>() {

                private val logger = LoggerFactory.getLogger(Silent::class.java)

                override fun processElement(value: Row, ctx: ReadOnlyContext, out: Collector<Row>) {

                    val tableName = value.getField(0) as String
                    val dataModelID = value.getField(1) as String
                    val mission = value.getField(2) as String
                    val tableDataString = value.getField(3) as String
                    val tableData = RowUtil.fromTableData(tableDataString)
                    val streamName = value.getField(4) as String
                    val calculateRow = value.getField(5) as Row
                    val newRecall = value.getField(6) as String

                    val columnList = tableColumnsM[streamName] ?: return

                    val missionIDList = mission.split(",")
                    val rules = ctx.getBroadcastState(silentRuleDescriptor)
                    // missionID --->  silent interval
                    val mission2intervalM = mutableMapOf<String, Long>()
                    // missionID_resourceID  ---->   column
                    val missionResource2columnM = mutableMapOf<String, String>()
                    rules.immutableEntries().forEach {
                        val silentRule = it.value
                        mission2intervalM[it.key] = silentRule.silentInterval
                        silentRule.resources.forEach { resourceDescriptor ->
                            missionResource2columnM[it.key + resourceDescriptor.resourceID] = resourceDescriptor.column
                        }
                    }
                    for (missionID in missionIDList) {
                        val silentInterval = mission2intervalM[missionID] ?: defaultSilentMills

                        val targetColumn = missionResource2columnM[missionID + tableName]
                            ?: (defaultResourceColumnM[streamName] ?: "usernum")
                        logger.info("targetColumn: $targetColumn")
                        val index = columnList.indexOf(targetColumn)
                        logger.info("index: $index")
                        if (index == -1) continue
                        val targetValue = calculateRow.getField(index) as String
                        val row = Row(8)
                        row.setField(0, streamName)
                        row.setField(1, dataModelID)
                        row.setField(2, missionID)
                        row.setField(3, tableData)
                        row.setField(4, "silent")
                        row.setField(5, targetValue)
                        row.setField(6, silentInterval)
                        row.setField(7, newRecall)
                        out.collect(row)
                    }
                }

                private fun addSilentMissionRule(missionID: String, silentRule: SilentRule, ctx: Context) {
                    val missionRuleDescriptor = ctx.getBroadcastState(silentRuleDescriptor)
                    missionRuleDescriptor.put(missionID, silentRule)
                }

                private fun deleteSilentMissionRule(missionID: String, ctx: Context) {
                    val missionRuleDescriptor = ctx.getBroadcastState(silentRuleDescriptor)
                    missionRuleDescriptor.remove(missionID)
                }

                @Suppress("UNCHECKED_CAST")
                override fun processBroadcastElement(value: ObjectNode, ctx: Context, out: Collector<Row>) {
                    try {
                        val objectMapper = ObjectMapper().registerKotlinModule()
                            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                        val modelMission = objectMapper.convertValue(value, ModelMessageOfMission::class.java)
                        when (modelMission.option) {
                            "add" -> {
                                modelMission.runlets.find { it.name == runletName }?.apply {
                                    this.functors.firstOrNull {
                                        it.functor == "silent"
                                    }?.apply {
                                        val silentInterval = (this.properties["silent-interval"] as Int).toLong()
                                        val timeUnit = TimeUnit.valueOf((this.properties["timeUnit"] as String))
                                        val resourceList = this.properties["resources"] as List<Map<String, Any>>
                                        val missionResourceDescriptor = resourceList.map {
                                            val resourceID = it["resourceID"] as String
                                            val column = it["column"] as String
                                            ResourceDescriptor(resourceID, column)
                                        }.toList()
                                        val silentRule = SilentRule(timeUnit.toMillis(silentInterval), missionResourceDescriptor)
                                        logger.info("add silent mission interval: $silentInterval")
                                        addSilentMissionRule(modelMission.id, silentRule, ctx)
                                    }
                                }
                            }
                            "delete" -> deleteSilentMissionRule(modelMission.id, ctx)
                        }
                    } catch (e: Exception) {
                        logger.error(ExceptionUtils.getStackTrace(e))
                    }
                }
            })
            .returns(
                RowTypeInfo(
                    arrayOf(
                        Types.STRING, Types.STRING, Types.STRING, TypeInformation.of(Row::class.java), Types.STRING, Types.STRING, Types.LONG, Types.STRING
                    ),
                    arrayOf(
                        "tableName", "modelID", "missionID", "tableData", "resultTableName", "targetValue", "silentInterval", "recallDescribe"
                    )
                )
            )
            .keyBy("missionID")
            .process(object : KeyedProcessFunction<Tuple, Row, Row>() {

                @Transient
                private lateinit var lastState: ValueState<Long>
                private lateinit var lastRow: ValueState<Row>

                private val logger = LoggerFactory.getLogger(Silent::class.java)

                override fun open(parameters: Configuration) {
                    val lastStateDescriptor: ValueStateDescriptor<Long> = ValueStateDescriptor("lastTimestamp", Long::class.java)
                    val lastRowDescriptor: ValueStateDescriptor<Row> = ValueStateDescriptor("lastRow", Row::class.java)
                    lastState = runtimeContext.getState(lastStateDescriptor)
                    lastRow = runtimeContext.getState(lastRowDescriptor)
                }

                override fun processElement(value: Row, ctx: Context, out: Collector<Row>) {
                    val tableName = value.getField(0) as String
                    val modelID = value.getField(1) as String
                    val missionID = value.getField(2) as String
                    val tableData = value.getField(3) as Row
                    val resultTableName = value.getField(4) as String
                    val targetValue = value.getField(5) as String
                    val silentInterval = value.getField(6) as Long
                    val newRecall = value.getField(7) as String
                    // 之前的状态时间
                    val lastActiveTimestamp = lastState.value() ?: Long.MAX_VALUE
                    logger.info("silent interval: $silentInterval")
                    logger.info("last: $lastActiveTimestamp")
                    if (silentInterval < 0) return
                    val currentTimestamp = System.currentTimeMillis()
                    logger.info("current: $currentTimestamp")
                    lastState.update(currentTimestamp)
                    lastRow.update(value)
                    // 定时间隔，在最后一条数据到来的silentInterval时间之后触发定时的逻辑
                    val nextTimer = if (lastActiveTimestamp != Long.MAX_VALUE) {
                        lastActiveTimestamp + silentInterval
                    } else {
                        currentTimestamp + silentInterval
                    }
                    logger.info("next: $nextTimer")
                    ctx.timerService().registerProcessingTimeTimer(nextTimer)
                    // 如果超过静默时间间隔，发送数据
                    if (currentTimestamp - lastActiveTimestamp >= silentInterval) {
                        val row = Row(7)
                        row.setField(0, tableName)
                        row.setField(1, modelID)
                        row.setField(2, missionID)
                        row.setField(3, RowUtil.toTableData(tableData))
                        row.setField(4, resultTableName)
                        row.setField(5, Row.of(
                            tableName,
                            targetValue,
                            lastActiveTimestamp,
                            currentTimestamp
                        ))
                        row.setField(6, newRecall)
                        out.collect(row)
                    }
                }

                override fun onTimer(timestamp: Long, ctx: OnTimerContext, out: Collector<Row>) {
                    super.onTimer(timestamp, ctx, out)
                    val value = lastRow.value()
                    val lastActiveTimestamp = lastState.value() ?: Long.MAX_VALUE
                    val tableName = value.getField(0) as String
                    val modelID = value.getField(1) as String
                    val missionID = value.getField(2) as String
                    val tableData = value.getField(3) as Row
                    val resultTableName = value.getField(4) as String
                    val targetValue = value.getField(5) as String
                    val silentInterval = value.getField(6) as Long
                    val newRecall = value.getField(7) as String
                    logger.info("timer silent interval: $silentInterval")
                    logger.info("timer last: $lastActiveTimestamp")
                    logger.info("timer current: $timestamp")
                    val nextTimer = timestamp + silentInterval
                    logger.info("timer next: $nextTimer")
                    ctx.timerService().registerProcessingTimeTimer(nextTimer)
                    if (timestamp - lastActiveTimestamp >= silentInterval) {
                        val row = Row(6)
                        row.setField(0, tableName)
                        row.setField(1, modelID)
                        row.setField(2, missionID)
                        row.setField(3, RowUtil.toTableData(tableData))
                        row.setField(4, resultTableName)
                        row.setField(5, Row.of(
                            tableName,
                            targetValue,
                            lastActiveTimestamp,
                            timestamp
                        ))
                        row.setField(6, newRecall)
                        out.collect(row)
                    }
                    if (timestamp - lastActiveTimestamp > 24 * 60 * 60 * 1000) {
                        lastState.clear()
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
                        RowTypeInfo(
                            arrayOf(Types.STRING, Types.STRING, Types.LONG, Types.LONG),
                            arrayOf("warningTableName", "targetValue", "lastActiveTimestamp", "currentTimestamp")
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

        return mapOf("silent" to FlinkStream(inputMetadata, outputDS))
    }
}
