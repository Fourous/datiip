/*******************************************************************************
 * Copyright (c) 2020. DATIIP. All rights reserved.
 ******************************************************************************/

package com.datiip.rt.common.function.diversion

import org.apache.flink.streaming.api.collector.selector.OutputSelector
import org.apache.flink.types.Row

/**
 * 用于分流数据的拆分，根据资源ID拆分为多条流
 * 分流模型会过滤多种资源的数据，符合过滤规则的数据将被写入到固定的kafka topic: diversion_result中，导致diversion_result中存在多种资源数据
 * 由于后续的模型处理需要单一数据源的数据，需要根据资源ID将diversion_result这条流的数据拆分为多条流
 * ps: flink推荐使用SideOutput结合OutputTag的方式实现流的拆分，经过测试此方案没有数据流出，暂时使用split的方式代替
 *
 * created by Xiao Zeng on 2020/9/23
 */
class SplitFunction(
    val tableNameIndex: Int
) : OutputSelector<Row> {

    override fun select(value: Row): MutableIterable<String> {
        val tableName = value.getField(tableNameIndex) as String
        return mutableListOf(tableName)
    }
}
