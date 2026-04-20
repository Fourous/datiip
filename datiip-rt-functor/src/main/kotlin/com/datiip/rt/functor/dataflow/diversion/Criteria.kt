/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.diversion

import com.datiip.rt.functor.FunctorFactory
import com.datiip.rt.functor.rule.RuleFunctor
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ArrayNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.module.kotlin.readValue
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import org.apache.flink.types.Row
import java.io.Serializable

/**
 * 规则表达式
 *
 * Created by YouWei Zhang on 2020/4/7.
 */
class Criteria(
    // 规则类型
    private val criteriaType: CriteriaType,
    // 规则列表
    private val criteriaList: List<Criteria>,
    // 规则算子列表
    private val functors: List<RuleFunctor>
) : Serializable {

    companion object {
        // 规则算子配置
        data class FunctorConf(
                val name: String,
                val functor: String,
                val inColumns: List<String>,
                val properties: Map<String, Any>
        )

        /**
         * 解析过滤规则
         *
         * @param columns 待处理的资源结构信息
         * @param type 过滤规则类型
         * @param rules 接收到的mission过滤规则
         */
        fun parse(columns: List<String>, type: CriteriaType, rules: ArrayNode): Criteria {
            val criteriaList = mutableListOf<Criteria>()
            val functors = mutableListOf<RuleFunctor>()
            rules.map {
                val rule = it as ObjectNode
                when (rule.fieldNames().next()) {
                    // criteria_or用于标识子类规则是“或”的关系
                    "criteria_or" -> {
                        criteriaList.add(parse(columns, CriteriaType.OR, rule["criteria_or"] as ArrayNode))
                    }
                    // criteria_and用于标识子类规则是“且”的关系
                    "criteria_and" -> {
                        criteriaList.add(parse(columns, CriteriaType.AND, rule["criteria_and"] as ArrayNode))
                    }
                    else -> {
                        // 实际执行过滤运算的算子，解析完成后添加到规则算子列表中
                        functors.add(parseFunctor(columns, rule))
                    }
                }
            }

            return Criteria(type, criteriaList.toList(), functors.toList())
        }

        private fun parseFunctor(columns: List<String>, objectNode: ObjectNode): RuleFunctor {
            val objectMapper = ObjectMapper().registerKotlinModule()
                    .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            val conf: FunctorConf = objectMapper.readValue(objectMapper.writeValueAsString(objectNode))
            // 读取rule算子配置信息
            val inColumns = conf.inColumns.map { columnName ->
                val index = columns.indexOf(columnName)
                if (index == -1) {
                    throw IllegalArgumentException("Column $columnName not found")
                }
                index
            }
            // 实例化rule算子
            return FunctorFactory.getRuleFunctorFromEnum(columns, conf.functor, inColumns, conf.properties)
                    ?: throw IllegalArgumentException("RuleEnum not support scalar functor ${conf.functor}")
        }
    }

    /**
     * 对数据进行过滤
     *
     * @param row 流数据
     */
    fun filter(row: Row): Boolean {
        return when (criteriaType) {
            CriteriaType.AND -> and(row)
            CriteriaType.OR -> or(row)
        }
    }

    /**
     * 且运算
     *
     * @param row 流数据
     */
    private fun and(row: Row): Boolean {
        // 层级遍历，如果子类规则有一个判定失败，则“且”关系判定失败
        criteriaList.forEach { subCriteria ->
            if (!subCriteria.filter(row)) {
                return false
            }
        }

        // 非“且”、“或”关系的其它rule算子判定，任意一个rule算子判定失败则整体失败
        functors.forEach { functor ->
            if (!functor(row)) {
                return false
            }
        }
        // “且“、”或“、其它rule算子都判定成功，则规则校验成功
        return true
    }

    /**
     * 或运算
     *
     * @param row 流数据
     */
    private fun or(row: Row): Boolean {
        // 如果规则都为空，则判定成功
        if (criteriaList.isEmpty() && functors.isEmpty()) {
            return true
        }
        // 层级遍历，如果子类规则有一个判定成功，则“或”关系判定成功
        criteriaList.forEach { subCriteria ->
            if (subCriteria.filter(row)) {
                return true
            }
        }
        // 非“且”、“或”关系的其它rule算子判定，有一个rule算子判定成功则整体成功
        functors.forEach { functor ->
            if (functor(row)) {
                return true
            }
        }

        return false
    }

    override fun toString(): String {
        return "Criteria(criteriaType=$criteriaType, criteriaList=$criteriaList, functors=$functors)"
    }
}
