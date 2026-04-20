/**************************************************************************************************
 * Copyright DATIIP. All rights reserved.
 **************************************************************************************************/

package com.datiip.rt.functor.dataflow

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.config.ApplicationConfig
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.functor.dataflow.diversion2.CombineDiversionRule
import com.datiip.rt.functor.dataflow.diversion2.DiversionRule
import com.datiip.rt.functor.dataflow.diversion2.OrDiversionRule
import com.datiip.rt.metadata.MetaData
import com.datiip.rt.metadata.Table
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
import org.apache.flink.api.java.typeutils.MapTypeInfo
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.streaming.api.datastream.DataStream
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction
import org.apache.flink.streaming.api.transformations.StreamTransformation
import org.apache.flink.streaming.api.transformations.UnionTransformation
import org.apache.flink.types.Row
import org.apache.flink.util.Collector
import org.redisson.Redisson
import org.redisson.client.codec.StringCodec
import org.redisson.config.Config
import org.slf4j.LoggerFactory
import java.util.ArrayList

/**
 * 分流算子
 * 分流规则： or | combine，不使用Criteria
 *
 * or:
 *   [
 *       {
 *           "filterType": "or",
 *           "resources": [
 *               {
 *                   "name": "R-440100-1000000017",
 *                   "fields": [
 *                       "usernum",
 *                       "relatenum"
 *                   ]
 *                }
 *            ],
 *            "diversionType": "msisdn",
 *            "targets": "13419581002,18812348765"
 *        }
 *    ]
 * 对于此规则将会过滤 usernum = 13419581002 or usernum = 18812348765 or relatenum = 13419581002 or relatenum = 18812348765
 *
 * combine:
 *   [
 *       {
 *           "filterType": "combine",
 *           "resources": [
 *               {
 *                   "name": "R-440100-1000000017",
 *                   "fields": [
 *                       "usernum",
 *                       "relatenum"
 *                   ]
 *                }
 *            ],
 *            "splitter": "_",
 *            "diversionType": "msisdn",
 *            "targets": "13419581002_15511112222,18812348765_13873627381"
 *        }
 *    ]
 * 对于此规则将会过滤 (usernum = 13419581002 and relatenum = 15511112222) or (usernum = 18812348765 or relatenum = 13873627381)
 *
 *
 *
 *
 * Created by YouWei Zhang on 2020/5/7.
 */
class Diversion2(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    companion object {
        /**
         * 分流算子输出的Row结构
         */
        val diversionTypeInfo = RowTypeInfo(
            arrayOf(Types.STRING, Types.STRING, Types.STRING),
            arrayOf("tableName", "missions", "tableData")
        )

        /**
         * 分流过滤规则信息广播
         * key --->
         * value --->
         */
        val tableRulesMMDesc = MapStateDescriptor<String, Map<String, DiversionRule>>(
            "tableRulesMM",
            BasicTypeInfo.STRING_TYPE_INFO,
            MapTypeInfo(
                BasicTypeInfo.STRING_TYPE_INFO,
                TypeInformation.of(DiversionRule::class.java)))

        /**
         * 过滤规则与任务id集合关联关系广播
         * key  --->  过滤规则
         * value --->  mission任务id集合
         */
        val targetMissionsMDesc = MapStateDescriptor<String, String>(
            "targetMissionsM",
            BasicTypeInfo.STRING_TYPE_INFO,
            BasicTypeInfo.STRING_TYPE_INFO)

        /**
         * 过滤规则json数据广播
         */
        val missionConditionsMDesc = MapStateDescriptor<String, ArrayNode>(
            "missionConditionsM",
            BasicTypeInfo.STRING_TYPE_INFO,
            TypeInformation.of(ArrayNode::class.java))
    }

    override fun invoke(
        inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
        missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>> {
        val tables = mutableListOf<Table>()
        val dataStreams = mutableListOf<DataStream<Row>>()
        runlet.depends.forEach {
            val streamList = inputStreams[it.name] ?: throw IllegalArgumentException("runlet not found, ${it.name}")
            val flinkStream = streamList[it.stream]
                ?: throw IllegalArgumentException("Input stream not found, ${it.stream}")
            tables.addAll(flinkStream.metadata.tables)
            dataStreams.add(flinkStream.dataStream)
        }

        val stream = if (dataStreams.size == 1) {
            // 如果只接入了一种资源，直接使用
            dataStreams[0]
        } else {
            // 如果接入了多种资源，对多个数据流进行union后使用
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

        val inFlinkStream = FlinkStream(MetaData(tables), stream)

        val tableColumnsM = inFlinkStream.metadata.tables.map { table ->
            table.name to table.columns.map { it.name }
        }.toMap()

        val inputTypeInfo = inFlinkStream.dataStream.type as RowTypeInfo
        val tableNameIndex = inputTypeInfo.getFieldIndex("tableName")
        if (tableNameIndex == -1) {
            throw IllegalArgumentException("No tableName field in dataStream")
        }

        val tableDataIndex = inputTypeInfo.getFieldIndex("tableData")
        if (tableDataIndex == -1) {
            throw IllegalArgumentException("No tableData field in dataStream")
        }
        // redis配置
        val redisConfig = ApplicationConfig.redisConfig.toJSON()
        val outDataStream = inFlinkStream.dataStream
            .connect(missionStream.broadcast(tableRulesMMDesc, targetMissionsMDesc, missionConditionsMDesc))
            .process(object : BroadcastProcessFunction<Row, ObjectNode, Row>() {

                private val logger = LoggerFactory.getLogger(Diversion2::class.java)

                override fun processElement(value: Row?, ctx: ReadOnlyContext, out: Collector<Row>) {
                    if (value == null) return

                    val tableName = value.getField(tableNameIndex) as String
                    val tableRow = RowUtil.fromTableData(value.getField(tableDataIndex) as String)

                    val tableRulesMM = ctx.getBroadcastState(tableRulesMMDesc)
                    // 获取资源关联的所有过滤规则
                    val rulesM = tableRulesMM.get(tableName) ?: emptyMap()
                    // 获取过滤命中的过滤规则标识集合
                    val targets = if(rulesM.isNullOrEmpty()){
                        emptySet()
                    }else{
                        rulesM.flatMap { it.value.getTargets(tableRow) }.toSet()
                    }

                    val targetMissionsM = ctx.getBroadcastState(targetMissionsMDesc)

                    val wrapTarget = "notCondition"
                    val modelIDMissionIDs = targetMissionsM.get(wrapTarget)
                    val notConditions = when {
                        modelIDMissionIDs.isNullOrEmpty() -> {
                            emptySet()
                        }
                        else -> {
                            modelIDMissionIDs.split(",").toSet()
                        }
                    }
                    // 如果过滤规则标识关联的任务id存在，则输出数据
                    val missions = if(targets.isNullOrEmpty()){
                        if(notConditions.isEmpty()){
                            return
                        }else{
                            notConditions.joinToString(",")
                        }
                    }else{
                        val hasCondition = targets.mapNotNull { targetMissionsM.get(it) }
                            .flatMap { it.split(",") }.toSet()
                        val modelIDMissionIDSet = hasCondition + notConditions
                        modelIDMissionIDSet.joinToString(",")
                    }
                    if (missions.isEmpty()) {
                        return
                    }
                    val diversionRow = Row.of(tableName, missions, RowUtil.toTableData(tableRow))
                    out.collect(diversionRow)
                }

                /**
                 * 移除分流过滤规则
                 *
                 * @param modelID 模型id
                 * @param missionID 任务id
                 * @param ctx flink执行环境
                 */
                private fun removeMission(missionID: String, modelID: String, ctx: Context) {
                    val modelMissionStr = "$modelID:$missionID"
                    val missionCondM = ctx.getBroadcastState(missionConditionsMDesc)
                    // 如果mission不存在，则跳过
                    val conditionL = missionCondM.get(missionID) ?: return
                    val tableRulesMM = ctx.getBroadcastState(tableRulesMMDesc)
                    val targetMissionsM = ctx.getBroadcastState(targetMissionsMDesc)

                    if(conditionL.size() == 0){
                        val wrapTarget = "notCondition"
                        val missions = targetMissionsM.get(wrapTarget) ?: return
                        // 拼接所有的具有相同过滤规则的missionID
                        val leftMissions = missions.split(",").filter { it != modelMissionStr }.joinToString(",")
                        // 更新或者删除规则
                        if (leftMissions.isEmpty()) {
                            targetMissionsM.remove(wrapTarget)
                        } else {
                            targetMissionsM.put(wrapTarget, leftMissions)
                        }
                    }else{
                        // 循环遍历过滤规则json
                        conditionL.forEach { condition ->
                            // 过滤规则标签
                            val ruleName = (condition["diversionType"] as TextNode).textValue()
                            // 过滤规则资源列表
                            val resourceL = (condition["resources"] as ArrayNode)

                            resourceL.forEach resource@{ resource ->
                                // 资源名称
                                val resourceName = (resource["name"] as TextNode).textValue()
                                // 如果过滤规则不存在，则跳过当前规则
                                val rules = tableRulesMM.get(resourceName) ?: return@resource
                                val rule = rules[ruleName] ?: return@resource
                                // 过滤规则存在，计数器-1
                                rule.refTimesDec()
                                // 如果过滤规则无关联的任务，删除过滤规则，否则更新规则
                                if (rule.getRefTimes() == 0) {
                                    val leftRules = rules.filter { it.key != ruleName }
                                    if (leftRules.isEmpty()) {
                                        tableRulesMM.remove(resourceName)
                                    } else {
                                        tableRulesMM.put(resourceName, leftRules)
                                    }
                                }
                            }
                            val targetStr = (condition["targets"] as TextNode).textValue()
                            val targetsL = getTargets(targetStr, redisConfig)
                            // 遍历过滤规则值
                            targetsL.forEach target@{ target ->
                                val wrapTarget = "${ruleName}@$target"
                                val missions = targetMissionsM.get(wrapTarget) ?: return@target
                                // 拼接所有的具有相同过滤规则的missionID
                                val leftMissions = missions.split(",").filter { it != modelMissionStr }.joinToString(",")
                                // 更新或者删除规则
                                if (leftMissions.isEmpty()) {
                                    targetMissionsM.remove(wrapTarget)
                                } else {
                                    targetMissionsM.put(wrapTarget, leftMissions)
                                }
                            }
                        }
                    }

                    // 删除mission任务
                    missionCondM.remove(missionID)
                }

                /**
                 * 添加分流过滤规则
                 *
                 * @param modelID 模型id
                 * @param missionID 任务id
                 * @param conditions 过滤规则
                 * @param ctx flink执行环境
                 */
                private fun addMission(missionID: String, modelID: String, conditions: ArrayNode, ctx: Context) {
                    // 任务唯一标识
                    val modelMissionStr = "$modelID:$missionID"
                    val missionCondM = ctx.getBroadcastState(missionConditionsMDesc)
                    val tableRulesMM = ctx.getBroadcastState(tableRulesMMDesc)
                    val targetMissionsM = ctx.getBroadcastState(targetMissionsMDesc)

                    val objectMapper = ObjectMapper().registerKotlinModule()
                        .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    if(conditions.size() == 0){
                        val wrapTarget = "notCondition"
                        val missions = targetMissionsM.get(wrapTarget)?.split(",")?.toSet() ?: emptySet()
                        // 如果不存在则新增
                        if (!missions.contains(modelMissionStr)) {
                            targetMissionsM.put(wrapTarget, (missions + modelMissionStr).joinToString(","))
                        }
                    }else{
                        // 遍历规则json
                        conditions.forEach condition@{ condition ->
                            // 分流标签
                            val ruleName = (condition["diversionType"] as TextNode).textValue()
                            // 过滤类型
                            val ruleType = (condition["filterType"] as TextNode).textValue()
                            // 需要过滤的资源集合
                            val resourceL = (condition["resources"] as ArrayNode)
                            resourceL.forEach resource@{ resource ->
                                // 资源名称
                                val resourceName = (resource["name"] as TextNode).textValue()
                                // 获取不到表资源信息则跳过，因为无法解析
                                val resourceColumns = tableColumnsM[resourceName] ?: return@condition
                                // 获取需要过滤字段的字段下标
                                val fields = objectMapper.convertValue<List<String>>(
                                    (resource["fields"] as ArrayNode),
                                    object : TypeReference<List<String>>() {}
                                ).map {
                                    val index = resourceColumns.indexOf(it)
                                    if (index == -1) {
                                        return@condition
                                    }
                                    index
                                }
                                // 规则不存在则新增，存在则返回
                                val rules = tableRulesMM.get(resourceName) ?: mapOf()
                                val rule = rules[ruleName] ?: when (ruleType) {
                                    "or" -> OrDiversionRule(ruleName, fields)
                                    "combine" -> {
                                        val splitter = (condition["splitter"] as TextNode).textValue()
                                        CombineDiversionRule(ruleName, splitter, fields)
                                    }
                                    else -> return@condition
                                }
                                // 规则计数器+1
                                rule.refTimesIncr()
                                // 更新规则列表
                                tableRulesMM.put(resourceName, rules + (ruleName to rule))
                            }

                            val targetStr = (condition["targets"] as TextNode).textValue()
                            val targetsL = getTargets(targetStr, redisConfig)
                            // 遍历需要过滤的目标值
                            targetsL.forEach { target ->
                                val wrapTarget = "${ruleName}@$target"
                                val missions = targetMissionsM.get(wrapTarget)?.split(",")?.toSet() ?: emptySet()
                                // 如果不存在则新增
                                if (!missions.contains(modelMissionStr)) {
                                    targetMissionsM.put(wrapTarget, (missions + modelMissionStr).joinToString(","))
                                }
                            }
                        }
                    }
                    // 存储过滤规则信息json
                    missionCondM.put(missionID, conditions)
                }

                private fun getTargets(targetStr: String, redisConfig: String): List<String> {
                    return if (targetStr.startsWith("redisKey:")) {
                        val redissonClient = Redisson.create(Config.fromJSON(redisConfig))
                        val getRedisData = redissonClient.getList<String>(targetStr, StringCodec()).toList()
                        redissonClient.shutdown()
                        getRedisData
                    } else {
                        targetStr.split(",")
                    }
                }

                override fun processBroadcastElement(value: ObjectNode?, ctx: Context, out: Collector<Row>) {
                    try {
                        if (value == null) return

                        val option = (value["option"] as TextNode).textValue()
                        val missionID = (value["id"] as TextNode).textValue()
                        val modelID = (value["modelID"] as TextNode).textValue()
                        when (option) {
                            // 添加过滤规则
                            "add" -> {
                                removeMission(missionID, modelID, ctx)
                                addMission(missionID, modelID, value["conditions"] as ArrayNode, ctx)
                            }
                            // 删除过滤规则
                            "delete" -> removeMission(missionID, modelID, ctx)
                            else -> return
                        }
                    } catch (e: Exception) {
                        logger.error(ExceptionUtils.getStackTrace(e))
                    }
                }
            }, diversionTypeInfo)

        outDataStream.transformation.name = runlet.name
        outDataStream.parallelism = runlet.parallelism

        return mapOf("diversion" to FlinkStream(inFlinkStream.metadata, outDataStream))
    }
}
