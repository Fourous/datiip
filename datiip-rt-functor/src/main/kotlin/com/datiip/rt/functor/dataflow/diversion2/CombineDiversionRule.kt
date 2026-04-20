/**************************************************************************************************
 * Copyright DATIIP. All rights reserved.
 **************************************************************************************************/

package com.datiip.rt.functor.dataflow.diversion2

import org.apache.flink.types.Row
import java.io.Serializable

/**
 * 且，分流规则
 *
 * Created by YouWei Zhang on 2020/5/8.
 */
class CombineDiversionRule(
    // 规则标签
    val name: String,
    // 分隔符
    val splitter: String,
    // 过滤的属性下标集合
    val fields: List<Int>
) : DiversionRule(), Serializable {

    /**
     * 生成过滤规则标识
     * 拼接所有的生成一个唯一的过滤规则标识，只有全部属性值命中才判定成功
     *
     * @param row 流数据
     */
    override fun getTargets(row: Row): Set<String> {
        val value = fields.joinToString(splitter) { index -> row.getField(index) as String? ?: "" }
        return setOf("${name}@$value")
    }
}


