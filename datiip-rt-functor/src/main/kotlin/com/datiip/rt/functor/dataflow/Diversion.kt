/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow

import com.datiip.rt.common.FlinkStream
import com.datiip.rt.common.row.RowUtil
import com.datiip.rt.functor.dataflow.diversion.Criteria
import com.datiip.rt.functor.dataflow.diversion.CriteriaType
import com.datiip.rt.functor.dataflow.diversion.TableRule
import com.datiip.rt.metadata.model.Runlet
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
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
 * 分流算子
 *
 * Created by YouWei Zhang on 2020/4/5.
 */

class Diversion(val modelID: String, val runlet: Runlet) : DataflowFunctor {

    companion object {
        /**
         * 分流算子输出的Row结构
         */
        val diversionTypeInfo = RowTypeInfo(
                arrayOf(Types.STRING, Types.STRING, Types.STRING),
                arrayOf("tableName", "missions", "tableData")
        )

        /**
         * 分流算子接收的过滤规则信息
         */
        val tableRuleDescriptor = MapStateDescriptor<String, TableRule>("diversionTableRule",
                BasicTypeInfo.STRING_TYPE_INFO, TypeInformation.of(TableRule::class.java))

        /**
         * 任务关联的过滤规则列表，通过规则id去规则过滤集合中取对应的过滤规则
         */
        val missionRuleDescriptor = MapStateDescriptor<String, List<String>>("diversionMissionRule",
                BasicTypeInfo.STRING_TYPE_INFO, ListTypeInfo(String::class.java))
    }

    override fun invoke(
            inputStreams: Map<String, Map<String, FlinkStream<Row>>>,
            missionStream: DataStream<ObjectNode>
    ): Map<String, FlinkStream<Row>> {
        val (dataflowName, streamName) = runlet.depends[0]
        val inFlinkStream = inputStreams[dataflowName]?.get(streamName)
                ?: throw IllegalArgumentException("Input stream not found")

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

        val outDataStream = inFlinkStream.dataStream
                .connect(missionStream.broadcast(tableRuleDescriptor, missionRuleDescriptor))
                .process(object : BroadcastProcessFunction<Row, ObjectNode, Row>() {
                    override fun processElement(value: Row?, ctx: ReadOnlyContext, out: Collector<Row>) {
                        if (value == null) return

                        val tableName = value.getField(tableNameIndex) as String
                        val tableRow = RowUtil.fromTableData(value.getField(tableDataIndex) as String)
                        val rules = ctx.getBroadcastState(tableRuleDescriptor)
                        val rule = rules.get(tableName) ?: return
                        val missions = rule.process(tableRow)
                        if (missions.isEmpty()) return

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
                        val tableRules = ctx.getBroadcastState(tableRuleDescriptor)
                        val missionRules = ctx.getBroadcastState(missionRuleDescriptor)
                        // 如果过滤规则不存在，直接跳过
                        val tables = missionRules.get(missionID) ?: return

                        // 遍历规则列表
                        tables.forEach { tableName ->
                            // 获取过滤规则
                            val rule = tableRules.get(tableName)
                            if (rule != null) {
                                // 如果过滤规则存在，则将要删除的任务id从规则中移除
                                val newRule = TableRule.copy(rule)
                                newRule.delete(modelID, missionID)
                                if (newRule.isEmpty()) {
                                    // 如果过滤规则关联的任务id为空，则删除规则
                                    tableRules.remove(tableName)
                                } else {
                                    tableRules.put(tableName, newRule)
                                }
                            }
                        }
                        // 移除对应的任务
                        missionRules.remove(missionID)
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
                        // 根据过滤规则json，转换成对应的Criteria表达式
                        val tableCriteriaM = conditions.map { condition ->
                            val tableName = (condition["resource"] as TextNode).textValue()
                            val rules = condition["rules"] as ArrayNode
                            val columns = tableColumnsM[tableName]
                                    ?: throw IllegalArgumentException("Table ($tableName) not found")
                            val criteria = Criteria.parse(columns, CriteriaType.OR, rules)
                            tableName to criteria
                        }.toMap()
                        // 删除已经存在的mission过滤规则
                        removeMission(missionID, modelID, ctx)

                        val tableRules = ctx.getBroadcastState(tableRuleDescriptor)
                        val missionRules = ctx.getBroadcastState(missionRuleDescriptor)
                        // 遍历规则表达式列表
                        tableCriteriaM.forEach { tableName, criteria ->
                            val rule = tableRules.get(tableName)
                            // 如果过滤规则不存在则新建，存在则复制
                            val newRule = if (rule != null) {
                                TableRule.copy(rule)
                            } else {
                                TableRule(tableName)
                            }
                            // 建立过滤规则与任务id之间的对应关系
                            newRule.add(modelID, missionID, criteria)
                            tableRules.put(tableName, newRule)
                        }
                        // 新增/替换原有的过滤规则
                        missionRules.put(missionID, tableCriteriaM.keys.toList())
                    }

                    private val logger = LoggerFactory.getLogger(Diversion::class.java)

                    override fun processBroadcastElement(value: ObjectNode?, ctx: Context, out: Collector<Row>) {
                        if (value == null) return

                        try {
                            val option = (value["option"] as TextNode).textValue()
                            val missionID = (value["id"] as TextNode).textValue()
                            val modelID = (value["modelID"] as TextNode).textValue()
                            when (option) {
                                // 添加过滤规则
                                "add" -> addMission(missionID, modelID, value["conditions"] as ArrayNode, ctx)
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
