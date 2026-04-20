/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.diversion

import org.apache.flink.types.Row
import java.io.Serializable

/**
 * 资源的过滤规则
 *
 * Created by YouWei Zhang on 2020/4/7.
 */
class TableRule(val tableName: String) : Serializable {
    companion object {
        /**
         * 工具方法，复制指定的过滤规则
         *
         * @param tableRule 过滤规则
         */
        fun copy(tableRule: TableRule): TableRule {
            val out = TableRule(tableRule.tableName)
            tableRule.rules.forEach { modelID, modelRule ->
                out.rules[modelID] = modelRule.toMutableMap()
            }
            return out
        }
    }

    /**
     * 过滤规则存储
     * key --->  模型id
     * value --->  key  ---> 任务id
     *            value ---> 过滤规则
     */
    val rules: MutableMap<String, MutableMap<String, Criteria>> = mutableMapOf()

    /**
     * 添加过滤规则
     * 相同的过滤规则是多个模型、多个任务共用的，避免重复创建相同的规则，节省资源
     *
     * @param modelID 模型id
     * @param missionID 任务id
     * @param criteria 过滤规则
     */
    fun add(modelID: String, missionID: String, criteria: Criteria) {
        if (!rules.containsKey(modelID)) {
            rules[modelID] = mutableMapOf(missionID to criteria)
        } else {
            rules[modelID]!![missionID] = criteria
        }
    }

    /**
     * 删除过滤规则
     *
     * @param modelID 模型id
     * @param missionID 任务id
     */
    fun delete(modelID: String, missionID: String) {
        rules[modelID]?.remove(missionID)
        // 如果模型对应的任务列表为空，则删除模型的所有规则
        if (rules[modelID]?.isEmpty() == true) {
            rules.remove(modelID)
        }
    }

    /**
     * 规则列表是否为空
     */
    fun isEmpty(): Boolean {
        return rules.isEmpty()
    }

    /**
     * 实际的规则处理逻辑执行
     * 遍历所有的规则列表，如果有命中则产生一条数据
     *
     * @param row 流数据
     */
    fun process(row: Row): String {
        val missionList = mutableListOf<String>()
        rules.forEach { modelID, modelRule ->
            modelRule.forEach { missionID, criteria ->
                if (criteria.filter(row)) {
                    missionList.add("$modelID:$missionID")
                }
            }
        }

        return missionList.joinToString(",")
    }
}
