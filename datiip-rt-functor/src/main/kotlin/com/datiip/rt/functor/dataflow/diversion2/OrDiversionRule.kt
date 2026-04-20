/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.functor.dataflow.diversion2

import org.apache.flink.types.Row
import java.io.Serializable

/**
 * 或，分流规则
 */
class OrDiversionRule(val name: String, val fields: List<Int>) : DiversionRule(), Serializable {

    /**
     * 生成过滤规则标识
     * 根据每个属性生成多个过滤规则标识，任意一个过滤规则标识命中则判定成功
     *
     * @param row 流数据
     */
    override fun getTargets(row: Row): Set<String> {
        val targets = mutableSetOf<String>()
        fields.forEach { index ->
            val value = row.getField(index) as String?
            if (!value.isNullOrEmpty()) {
                targets.add("${name}@$value")
            }
        }

        return targets.toSet()
    }
}
